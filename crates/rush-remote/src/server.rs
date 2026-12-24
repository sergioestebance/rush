//! rush serve: an HTTP server in front of this machine's session hosts,
//! for the web app and for rush on other machines. A serve with peers is a
//! hub, proxying to theirs.
//!
//! After Go's internal/remote/server.go (Server :35, StartRequest :52,
//! Session :67, Machine :73, Handler :81, secure :108, webOn :120, noCache
//! :132, tokenOK :139, auth :147, sameOrigin :190, login :203, signIn
//! :222, logout :234, isHTTPS :241, machines :245, list :253, start :262,
//! allowedCwd :309, validID :336, remoteOps :348, remoteOp :354, Picture
//! :380, savePictures :398, op :428, proxy :489, events :524, sse :587,
//! pump :602, wireLine :631, sendHistory :677, readJSONMost :719, clip
//! :731, writeJSON :738, fail :744, Run :754), pair.go's handler and
//! reachedAt (:100, :120), devices.go's handlers (:200, :209) and watch.go's
//! push handlers (:15, :23). From the fork: remove (server.go:792), the
//! synced frames (server.go:918, :1016; resume.go:171), the commands
//! frames (server.go:910, :1062), the history route (server.go:171), a
//! stream's tail of turns in place of its last events (server.go:915,
//! :939; see resume.rs) and the caller's MCP servers (StartRequest.MCP
//! :97-120, allowedMCP :462, mcpName :574; the mcp op :725-786, mcpWait
//! :488, mcpByRestart :502, restartWhenQuiet :530, awaitReply :548).

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use rush_core::adapter::{
    AdapterRef, MCP_MOST, McpServer, Profile, Registry, Session as AgentSession, migrated,
    read_history,
};
use rush_core::event::{self, Event};
use rush_core::wire::RawJson;
use rush_host::{Away, Info};
use rush_state::Time;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::{Config, current, hex, rand_bytes};
use crate::ctx::Ctx;
use crate::devices::{Device, Devices, LiveConns, device_name, same};
use crate::expose::{Log, Up, expose, fields, say};
use crate::http::{self, Request, Response};
use crate::pair::{PairCodes, Pairing};
use crate::push::{Notice, Push, Subscription};
use crate::resume::{ring_from, send_file_tail};

/// A new session as a remote client asks for it: what the web app's form
/// offers, and nothing that reaches past the agent.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StartRequest {
    pub cwd: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub agent: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub profile: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// The session id of a past session rush didn't start: it carries on
    /// in rush, with its own agent and folder.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub resume: String,
    /// The agent's permission mode, in place of the one rush's settings
    /// start it with.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mode: String,
    /// The conversation a new session starts as a copy of, under an id of
    /// its own, leaving the original as it is.
    #[serde(rename = "forkFrom", skip_serializing_if = "String::is_empty")]
    pub fork_from: String,
    /// The session's own system prompt: the host tells the agent it at
    /// every start, beside rush's own guidance, by whichever channel the
    /// agent reads. It is kept with the session, so a resume keeps it.
    #[serde(rename = "systemPrompt", skip_serializing_if = "String::is_empty")]
    pub system_prompt: String,
    /// Labels the host carries in its info, for the client that started it
    /// to know its own sessions by (an owner, a chat id).
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub meta: BTreeMap<String, String>,
    /// The program run in place of the agent's own, by full path, from one
    /// of serve's programs folders.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub binary: String,
    /// Added to the agent's environment, on a serve with programs folders.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// MCP servers the agent runs beside rush's own, by name, each program
    /// from one of serve's programs folders.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp: BTreeMap<String, McpSpec>,
}

/// One MCP server a start or an mcp op asks for: its program, by full
/// path, its arguments, and what it adds to its environment (MCPSpec).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct McpSpec {
    pub command: String,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "rush_core::wire::nullvec::deserialize"
    )]
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl StartRequest {
    /// env as the host takes it, KEY=value, in name order (EnvList).
    pub fn env_list(&self) -> Vec<String> {
        self.env.iter().map(|(k, v)| format!("{k}={v}")).collect()
    }

    /// mcp as the host takes it, in name order (MCPList).
    pub fn mcp_list(&self) -> Vec<McpServer> {
        mcp_list(&self.mcp)
    }
}

/// servers as the host takes them, in name order (mcpList).
fn mcp_list(servers: &BTreeMap<String, McpSpec>) -> Vec<McpServer> {
    servers
        .iter()
        .map(|(name, m)| McpServer {
            name: name.clone(),
            command: m.command.clone(),
            args: m.args.clone(),
            env: m.env.clone(),
        })
        .collect()
}

/// Whether name is fit for a caller's MCP server: what an agent puts in its
/// tools' names (mcpName, ^[A-Za-z0-9_-]{1,64}$), and none of rush's own,
/// its tools' server or a plugin's (rush-<plugin>).
fn mcp_name_ok(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && name != rush_bundled::agtools::SERVER
        && !name.starts_with(rush_plugin::SERVER_PREFIX)
}

/// Whether labels a remote client asked for are fit to store: a few short
/// ones, none of rush's own (metaOK).
pub fn meta_ok(m: &BTreeMap<String, String>) -> Result<(), String> {
    if m.len() > 16 {
        return Err("at most 16 labels".into());
    }
    for (k, v) in m {
        if k.is_empty() || k.len() > 64 || v.len() > 512 {
            return Err("a label's name must be 1 to 64 bytes and its value at most 512".into());
        }
        if k == "spawnedBy" {
            return Err(format!("label {k} is rush's own"));
        }
    }
    Ok(())
}

/// What a serve without programs folders says to a program, an
/// environment or an MCP server of a client's.
const NO_PROGRAMS: &str =
    "this serve runs only the agents' own programs, with their own environment";

/// Waits on c for the host's answer to the op with id, up to wait: Ok once
/// it took it, else the status to answer with and why (awaitReply).
fn await_reply(c: &rush_host::Client, id: &str, wait: Duration) -> Result<(), (u16, String)> {
    let end = std::time::Instant::now() + wait;
    loop {
        let left = end.saturating_duration_since(std::time::Instant::now());
        match c.lines.recv_timeout(left) {
            Ok(l) => {
                if let Ok(rush_host::Line::Reply { id: rid, error, .. }) = rush_host::decode(&l)
                    && rid == id
                {
                    return if error.is_empty() {
                        Ok(())
                    } else {
                        Err((502, error))
                    };
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err((502, "the session's host went away".into()));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                return Err((504, "the session's host did not answer".into()));
            }
        }
    }
}

/// Whether env may be added to an agent's or a server's environment: at
/// most 64 variables, none of rush's own (allowedEnv).
fn allowed_env(env: &BTreeMap<String, String>) -> Result<(), String> {
    if env.len() > 64 {
        return Err("at most 64 environment variables".into());
    }
    for (k, v) in env {
        if k.is_empty() || k.contains(['=', '\0']) || v.contains('\0') {
            return Err(format!("the environment variable {k:?} can't be set"));
        }
        if k.starts_with("RUSH_") {
            return Err(format!("{k} is rush's own"));
        }
    }
    Ok(())
}

/// Whether s is a conversation's id, a UUID (host.ConversationID).
fn conversation_id(s: &str) -> bool {
    let parts: Vec<&str> = s.split('-').collect();
    parts.len() == 5
        && parts
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(p, n)| p.len() == n && p.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// A session as serve lists it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Session {
    #[serde(flatten)]
    pub info: Info,
    #[serde(default)]
    pub alive: bool,
}

/// One machine the web app shows: this one, or a peer.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Machine {
    pub name: String,
    #[serde(rename = "self", default, skip_serializing_if = "std::ops::Not::not")]
    pub me: bool,
}

/// An error as serve answers it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ErrorBody {
    #[serde(alias = "Error")]
    pub error: String,
}

/// Starts a session as rush session start does.
pub type StartFn = Arc<dyn Fn(&StartRequest) -> Result<Info, String> + Send + Sync>;

/// Restarts session id's host with MCP servers added to its own.
pub type RestartMcpFn = Arc<dyn Fn(&str, &[McpServer]) -> Result<(), String> + Send + Sync>;

/// How long serve waits for a host from before mcp ops to end its turn
/// (quietWaitMost).
const QUIET_WAIT_MOST: Duration = Duration::from_secs(24 * 3600);

const COOKIE: &str = "rush_token";

/// One machine's rush serve.
pub struct Server {
    pub config: Config,
    pub token: String,
    /// Starts a session as rush session start does.
    pub start: Option<StartFn>,
    /// The folders whose programs a start may run in place of an agent's
    /// own, with an environment of the client's: none takes neither.
    pub programs: Vec<PathBuf>,
    /// Sends notifications, when set up.
    pub push: Option<Arc<Push>>,
    /// The agents, for reading a session's history and the sessions rush
    /// didn't start.
    pub reg: Registry,
    /// The pause after a bad sign-in (tests: none).
    pub bad_guess: Duration,
    /// How long a delete waits for a running session to stop.
    pub delete_wait: Duration,
    /// How long an mcp op waits for the host's answer: past the 30 s its
    /// agent has to start the servers live (mcpWait).
    pub mcp_wait: Duration,
    /// How often serve looks whether a host from before mcp ops that an
    /// mcp op found mid-turn is between turns yet (quietPoll).
    pub quiet_poll: Duration,
    /// Restarts a session's host on this rush with MCP servers added, for
    /// an mcp op to a host from before mcp ops; None is
    /// rush_host::restart_with_mcp (RestartMCP).
    pub restart_mcp: Option<RestartMcpFn>,
    /// The sessions whose host from before mcp ops waits for its turn to
    /// end, to be restarted with MCP servers (quietRestarts).
    quiet_restarts: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    hosts: Mutex<rush_host::Lister>,
    pub(crate) pairs: PairCodes,
    pub(crate) devs: Devices,
    pub(crate) live: LiveConns,
    /// Each SSH device's rush.
    pub(crate) tuis: crate::sshd::Tuis,
    /// The sign-ins the login API has under way (logins.rs).
    pub(crate) flows: crate::logins::Flows,
    /// How long one waits to be finished: logins::FLOW_FOR.
    pub flow_for: Duration,
}

impl Server {
    pub fn new(config: Config, token: String, reg: Registry) -> Server {
        Server {
            config,
            token,
            start: None,
            programs: Vec::new(),
            push: None,
            reg,
            bad_guess: Duration::from_secs(1),
            delete_wait: Duration::from_secs(10),
            mcp_wait: Duration::from_secs(45),
            quiet_poll: Duration::from_secs(1),
            restart_mcp: None,
            quiet_restarts: Arc::default(),
            hosts: Mutex::default(),
            pairs: PairCodes::default(),
            devs: Devices::default(),
            live: LiveConns::default(),
            tuis: crate::sshd::Tuis::default(),
            flows: crate::logins::Flows::default(),
            flow_for: crate::logins::FLOW_FOR,
        }
    }

    /// Serve's whole HTTP surface, as one handler.
    pub fn handler(self: &Arc<Self>) -> http::Handler {
        let s = self.clone();
        Arc::new(move |r: &Request| {
            let mut resp = s.route(r);
            secure(&mut resp);
            resp
        })
    }

    fn route(&self, r: &Request) -> Response {
        let p = r.path.as_str();
        if p == "/api/login" && r.method == "POST" {
            return self.login(r);
        }
        if p == "/api/logout" && r.method == "POST" {
            return logout(r);
        }
        if p.starts_with("/api/") || p.starts_with("/m/") {
            return self.auth(r);
        }
        if !current().web {
            return text(
                404,
                "The web app is off on this machine: Settings › Remote in rush turns it on.\n",
            );
        }
        let mut resp = crate::web::serve(r);
        // FileServer drops it from an error.
        if resp.status < 400 {
            resp.set("Cache-Control", "no-cache");
        }
        resp
    }

    fn token_ok(&self, t: &str) -> bool {
        !t.is_empty() && same(t.as_bytes(), self.token.as_bytes())
    }

    /// Lets through a request with the token, as a bearer (rush on another
    /// machine, a hub) or the browser's cookie. A browser's request that
    /// changes anything must be JSON from this origin.
    fn auth(&self, r: &Request) -> Response {
        if let Some(b) = r.header("authorization").strip_prefix("Bearer ") {
            if !self.token_ok(b) {
                return fail(401, "bad token");
            }
            return self.api(r, None);
        }
        let Some(c) = r.cookie(COOKIE) else {
            return fail(401, "sign in");
        };
        if r.method != "GET"
            && r.method != "HEAD"
            && (!self.same_origin(r) || !r.header("content-type").starts_with("application/json"))
        {
            return fail(403, "cross-origin request refused");
        }
        let mut cookie = None;
        let mut dev = self.devs.web(&c);
        if dev.is_none() && self.token_ok(&c) {
            // A cookie from before devices becomes one, so it can be
            // revoked: at the app's first request, which it makes alone.
            dev = Some(Device::default());
            if r.path == "/api/machines" {
                match self.sign_in(r) {
                    Ok((d, set)) => {
                        dev = Some(d);
                        cookie = Some(set);
                    }
                    Err(e) => return fail(500, &e),
                }
            }
        }
        let Some(dev) = dev else {
            return fail(401, "sign in");
        };
        let _live = self.live.add(&dev.id, r.ctx.clone());
        let mut resp = self.api(r, Some(c));
        if let Some(set) = cookie {
            resp.add("Set-Cookie", &set);
        }
        resp
    }

    /// The API behind auth.
    fn api(&self, r: &Request, cookie: Option<String>) -> Response {
        let segs: Vec<&str> = r.path.trim_start_matches('/').split('/').collect();
        let m = r.method.as_str();
        let get = m == "GET" || m == "HEAD";
        let allow = |ok: bool, a: &str| -> Option<Response> {
            if ok {
                None
            } else {
                let mut x = text(405, "Method Not Allowed\n");
                x.set("Allow", a);
                Some(x)
            }
        };
        if segs.first() == Some(&"m") && segs.len() >= 3 {
            if cookie.is_some() && segs.get(2..4) == Some(&["api", "logins"][..]) {
                // Not through a hub either: the peer would see the hub's token.
                return fail(403, "only serve's token manages logins");
            }
            return self.proxy(r, segs[1]);
        }
        if let Some(resp) = self.logins_api(r, &segs, cookie.is_some()) {
            return resp;
        }
        match segs.as_slice() {
            ["api", "machines"] => allow(get, "GET, HEAD").unwrap_or_else(|| self.machines()),
            ["api", "agents"] => allow(get, "GET, HEAD").unwrap_or_else(|| self.agents()),
            ["api", "agents", kind, "choices"] if !kind.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.agent_choices(kind))
            }
            ["api", "sessions"] => match m {
                "GET" | "HEAD" => self.list(),
                "POST" => self.start_session(r),
                _ => allow(false, "GET, HEAD, POST").unwrap_or_else(|| fail(405, "")),
            },
            ["api", "sessions", "stream"] => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.sessions_stream(r, cookie))
            }
            ["api", "sessions", id] if !id.is_empty() => {
                allow(m == "DELETE", "DELETE").unwrap_or_else(|| self.remove(r, id))
            }
            ["api", "sessions", id, "events"] if !id.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.events(r, id))
            }
            ["api", "sessions", id, "history"] if !id.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| crate::resume::history(&self.reg, r, id))
            }
            ["api", "sessions", id, "events", "before"] if !id.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.page_history(r, id))
            }
            ["api", "sessions", id, "overview"] if !id.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.overview(id))
            }
            ["api", "sessions", id, "subagents"] if !id.is_empty() => {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.subagents(id))
            }
            ["api", "sessions", id, "subagents", sub, "events"]
                if !id.is_empty() && !sub.is_empty() =>
            {
                allow(get, "GET, HEAD").unwrap_or_else(|| self.subagent_history(r, id, sub))
            }
            ["api", "sessions", id, "op"] if !id.is_empty() => {
                allow(m == "POST", "POST").unwrap_or_else(|| self.op(r, id))
            }
            ["api", "git"] => allow(m == "POST", "POST").unwrap_or_else(|| self.git(r)),
            ["api", "others"] => allow(get, "GET, HEAD").unwrap_or_else(|| self.others()),
            ["api", "feed"] => match m {
                "GET" | "HEAD" => self.feed_list(),
                "POST" => self.feed_post(r),
                _ => allow(false, "GET, HEAD, POST").unwrap_or_else(|| fail(405, "")),
            },
            ["api", "pair"] => allow(m == "POST", "POST").unwrap_or_else(|| self.pair(r)),
            ["api", "devices"] => allow(get, "GET, HEAD").unwrap_or_else(|| self.list_devices()),
            ["api", "devices", id, "revoke"] if !id.is_empty() => {
                allow(m == "POST", "POST").unwrap_or_else(|| self.revoke_device(id))
            }
            ["api", "push"] => match m {
                "GET" | "HEAD" => self.push_key(),
                "POST" => self.push_subscribe(r),
                _ => allow(false, "GET, HEAD, POST").unwrap_or_else(|| fail(405, "")),
            },
            _ => text(404, "404 page not found\n"),
        }
    }

    /// Whether a browser's request came from this app: its Origin is the
    /// configured one, or the host it asked for.
    fn same_origin(&self, r: &Request) -> bool {
        let o = r.header("origin");
        if o.is_empty() {
            let site = r.header("sec-fetch-site");
            return site.is_empty() || site == "same-origin";
        }
        if !self.config.origin.is_empty() && o == self.config.origin.trim_end_matches('/') {
            return true;
        }
        url_host(o).is_some_and(|h| h == r.host())
    }

    fn login(&self, r: &Request) -> Response {
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct In {
            #[serde(alias = "Token")]
            token: String,
            /// A phone pairing: see pair.rs.
            #[serde(alias = "Code")]
            code: String,
        }
        let parsed = read_json::<In>(r, 1 << 20);
        let ok = self.same_origin(r)
            && parsed
                .as_ref()
                .is_ok_and(|i| self.token_ok(i.token.trim()) || self.pairs.take(i.code.trim()));
        if !ok {
            // A pause per bad guess, not a rate limiter; the token is 256 bits.
            std::thread::sleep(self.bad_guess);
            return fail(401, "that isn't this machine's token");
        }
        match self.sign_in(r) {
            Ok((_, set)) => {
                let mut resp = write_json(&json!({ "name": self.config.name }));
                resp.add("Set-Cookie", &set);
                resp
            }
            Err(e) => fail(500, &e),
        }
    }

    /// Makes this browser a device of its own; the cookie that says so.
    fn sign_in(&self, r: &Request) -> Result<(Device, String), String> {
        let (tok, dev) = self.devs.add_web(&device_name(r.header("user-agent")))?;
        let mut c = format!(
            "{COOKIE}={tok}; Path=/; Max-Age={}; HttpOnly",
            400 * 24 * 3600
        );
        if is_https(r) {
            c.push_str("; Secure");
        }
        c.push_str("; SameSite=Strict");
        Ok((dev, c))
    }

    fn machines(&self) -> Response {
        let mut out = vec![Machine {
            name: self.config.name.clone(),
            me: true,
        }];
        out.extend(self.config.peers.iter().map(|p| Machine {
            name: p.name.clone(),
            me: false,
        }));
        write_json(&out)
    }

    // A read never signs an agent in. Only ask the selected agent for
    // models: a lister can talk to a local model server.
    fn agents(&self) -> Response {
        let agents: Vec<_> = rush_host::kind::installed(&self.reg)
            .into_iter()
            .map(|a| json!({"kind": a.kind().as_str(), "name": a.name()}))
            .collect();
        write_json(&agents)
    }

    fn agent_choices(&self, kind: &str) -> Response {
        let Some(a) = rush_host::kind::installed(&self.reg)
            .into_iter()
            .find(|a| a.kind().as_str() == kind)
        else {
            return fail(404, "agent unavailable on this machine");
        };
        let mut choices = self.reg.choices_of(kind).unwrap_or_default();
        if choices.models.is_empty()
            && let Some(lister) = a.model_lister()
            && let Some(profile) = self.reg.profiles_of(&a).first()
        {
            choices.models = lister.list_models(profile);
        }
        let models: Vec<_> = choices
            .models
            .iter()
            .map(|m| json!({"id": m.id, "note": m.note, "context": m.context}))
            .collect();
        let efforts: Vec<_> = choices.efforts.iter().map(|e| &e.id).collect();
        write_json(&json!({"models": models, "efforts": efforts}))
    }

    /// Session lists and the Agents tab share parsed info files. Lister
    /// checks the directory and file metadata for changes on each call.
    fn hosts(&self) -> Arc<Vec<Arc<Info>>> {
        self.hosts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .list_shared()
    }

    /// This machine's sessions, each with whether its host is running.
    pub fn sessions(&self) -> Vec<Session> {
        self.hosts()
            .iter()
            .map(|info| {
                let info = Info::clone(info);
                let alive = rush_host::host_alive(&info);
                Session { info, alive }
            })
            .collect()
    }

    fn list(&self) -> Response {
        write_json(&self.sessions())
    }

    fn start_session(&self, r: &Request) -> Response {
        let mut req = match read_json::<StartRequest>(r, 1 << 20) {
            Ok(q) => q,
            Err(e) => return fail(400, &e),
        };
        if let Err(e) = meta_ok(&req.meta) {
            return fail(400, &e);
        }
        if !req.fork_from.is_empty() && (!req.resume.is_empty() || !conversation_id(&req.fork_from))
        {
            return fail(
                400,
                "a fork names one conversation to copy, and resumes none",
            );
        }
        if !req.resume.is_empty() {
            let Some(o) = crate::others::past_other(&self.reg, &req.resume) else {
                return fail(
                    404,
                    &format!("no past session {} on this machine", req.resume),
                );
            };
            req.agent = o.agent;
            req.cwd = o.cwd;
            req.profile.clear();
        }
        if let Some(rest) = req.cwd.strip_prefix('~')
            && (rest.is_empty() || rest.starts_with('/'))
        {
            let home = std::env::var("HOME").unwrap_or_default();
            req.cwd = format!("{home}{rest}");
        }
        if !Path::new(&req.cwd).is_absolute() {
            return fail(400, "the folder must be a full path");
        }
        if let Err(e) = self.allowed_cwd(&req.cwd) {
            return fail(403, &e);
        }
        if let Err(e) = self.allowed_program(&req) {
            return fail(403, &e);
        }
        let Some(start) = &self.start else {
            return fail(501, "this serve can't start sessions");
        };
        let info = match start(&req) {
            Ok(i) => i,
            Err(e) => {
                rush_events::log(
                    "remote-start-failed",
                    fields(
                        json!({ "agent": req.agent, "cwd": req.cwd, "resume": req.resume, "err": e }),
                    ),
                );
                return fail(400, &e);
            }
        };
        rush_host::events::log_event(
            &info.id,
            "remote-started",
            json!({ "agent": req.agent, "cwd": req.cwd, "resume": req.resume }),
        );
        if !req.resume.is_empty() {
            // It's rush's now.
            crate::others::forget();
        }
        let alive = rush_host::host_alive(&info);
        write_json(&Session { info, alive })
    }

    /// Whether a start's program and environment are ones this serve takes:
    /// none at all without programs folders, the program a file run from
    /// one of them, and no variable of rush's own (allowedProgram).
    pub fn allowed_program(&self, req: &StartRequest) -> Result<(), String> {
        if req.binary.is_empty() && req.env.is_empty() && req.mcp.is_empty() {
            return Ok(());
        }
        if self.programs.is_empty() {
            return Err(NO_PROGRAMS.into());
        }
        allowed_env(&req.env)?;
        self.allowed_mcp(&req.mcp)?;
        if req.binary.is_empty() {
            return Ok(());
        }
        self.serves_program(&req.binary)
    }

    /// Whether servers are MCP servers this serve runs, for a start or an
    /// mcp op: none without programs folders, each program from one of
    /// them, no name and no variable of rush's own (allowedMCP).
    pub fn allowed_mcp(&self, servers: &BTreeMap<String, McpSpec>) -> Result<(), String> {
        if servers.is_empty() {
            return Ok(());
        }
        if self.programs.is_empty() {
            return Err(NO_PROGRAMS.into());
        }
        if servers.len() > MCP_MOST {
            return Err(format!("at most {MCP_MOST} MCP servers"));
        }
        for (name, m) in servers {
            if !mcp_name_ok(name) {
                return Err(format!("an MCP server can't be named {name:?}"));
            }
            self.serves_program(&m.command)
                .and_then(|()| allowed_env(&m.env))
                .map_err(|e| format!("MCP server {name}: {e}"))?;
        }
        Ok(())
    }

    /// Whether prog is a program in one of this serve's programs folders,
    /// with its links followed (servesProgram).
    fn serves_program(&self, prog: &str) -> Result<(), String> {
        use std::os::unix::fs::PermissionsExt;
        if !Path::new(prog).is_absolute() {
            return Err("the program must be a full path".into());
        }
        match std::fs::metadata(prog) {
            Ok(m) if m.is_file() && m.permissions().mode() & 0o111 != 0 => {}
            _ => return Err(format!("{prog} isn't a program on this machine")),
        }
        let p = real(prog);
        if self
            .programs
            .iter()
            .any(|d| under(&p, &real(&d.to_string_lossy())))
        {
            return Ok(());
        }
        Err("that program isn't in one of this serve's program folders".into())
    }

    /// Whether a remote client may start a session in dir: never in rush's
    /// own folder (the tokens and keys serve holds), and where remote.json's
    /// workspaces list some, only in them.
    pub fn allowed_cwd(&self, dir: &str) -> Result<(), String> {
        if under(&real(dir), &real(&crate::config::dir().to_string_lossy())) {
            return Err("that folder is rush's own".into());
        }
        if self.config.workspaces.is_empty() {
            return Ok(());
        }
        if self
            .config
            .workspaces
            .iter()
            .any(|w| under(&real(dir), &real(w)))
        {
            return Ok(());
        }
        Err("that folder isn't one of this machine's workspaces".into())
    }

    /// Takes a session for good, as its owner deleting a chat does: a
    /// running one is stopped first, then its folder and scratch go, so
    /// the list no longer has it. A session already gone answers 404; one
    /// that won't stop in time, 409 (the fork's server.go:792, remove).
    fn remove(&self, r: &Request, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        if let Ok(info) = rush_host::read_info(id)
            && rush_host::host_alive(&info)
        {
            if let Ok(c) = rush_host::Client::dial(id) {
                let _ = c.stop();
            }
            let until = std::time::Instant::now() + self.delete_wait;
            while rush_host::host_alive(&info) {
                if std::time::Instant::now() >= until || !r.ctx.sleep(Duration::from_millis(20)) {
                    return fail(409, "the session didn't stop");
                }
            }
        }
        match rush_host::remove(id) {
            Ok(()) => Response::new(204, Vec::new()),
            Err(e) => fail(500, &e.to_string()),
        }
    }

    fn op(&self, r: &Request, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let o = match read_json::<RemoteOp>(r, OP_MOST) {
            Ok(o) => o,
            Err(e) => return fail(400, &e),
        };
        if !REMOTE_OPS.contains(&o.op.as_str()) {
            return fail(403, &format!("{:?} can't be sent remotely", o.op));
        }
        if o.op == "send" && o.text.trim().is_empty() && o.pictures.is_empty() {
            return fail(400, "nothing to send");
        }
        if let Some(a) = &o.away
            && !a.every.is_zero()
            && a.every < Duration::from_secs(60)
        {
            return fail(400, "check in at most once a minute");
        }
        if o.op != "send" && !o.pictures.is_empty() {
            return fail(400, "only a message takes images");
        }
        let mcp = o.op == "mcp";
        if mcp == o.mcp.is_empty() {
            return fail(400, "an mcp op, and only one, names MCP servers");
        }
        if let Err(e) = self.allowed_mcp(&o.mcp) {
            return fail(403, &e);
        }
        let info = rush_host::read_info(id);
        let mut woke = false;
        let mut err: Option<String> = None;
        let running = info.as_ref().is_ok_and(rush_host::host_alive);
        // A send wakes a stopped session, and so does an mcp op: the
        // servers are kept with it, for its agent's next start.
        if (o.op == "send" || mcp) && !running {
            woke = true;
            err = rush_host::ensure(id, "").err().map(|e| e.to_string());
        } else if let Err(e) = &info {
            err = Some(e.to_string());
        } else if !running {
            err = Some("the session isn't running".into());
        }
        let mut f = json!({ "op": o.op, "woke": woke });
        if !o.id.is_empty() {
            f["id"] = json!(o.id);
        }
        if !o.text.is_empty() {
            f["text"] = json!(clip(&o.text));
        }
        if let Some(e) = &err {
            f["err"] = json!(e);
        }
        rush_host::events::log_event(id, "remote-op", f);
        if let Some(e) = err {
            return fail(409, &e);
        }
        if let Ok(info) = &info
            && mcp
            && !woke
            && !info.takes_mcp()
        {
            return self.mcp_by_restart(id, info, mcp_list(&o.mcp));
        }
        let c = match rush_host::Client::dial(id) {
            Ok(c) => c,
            Err(e) => return fail(409, &e.to_string()),
        };
        let images = match save_pictures(id, &o.pictures) {
            Ok(p) => p,
            Err(e) => return fail(400, &e),
        };
        let mut hop = o.to_op();
        hop.images = images;
        if mcp {
            // The host takes servers as a list, each with its name, and
            // answers the id once it has them.
            hop = rush_host::Op::named("mcp");
            hop.id = hex(&rand_bytes(8));
            hop.mcp = mcp_list(&o.mcp);
        }
        if let Err(e) = c.send_op(hop.clone()) {
            return fail(502, &e.to_string());
        }
        if mcp && let Err((code, e)) = await_reply(&c, &hop.id, self.mcp_wait) {
            c.close();
            return fail(code, &e);
        }
        c.close();
        Response::new(202, Vec::new())
    }

    /// Answers an mcp op to session id's host that can't take it live
    /// (Info::takes_mcp): it restarts the host on this rush with servers,
    /// at once between turns (202 once the new host runs), else once the
    /// turn has ended (409 now, so the caller tries again). A session that
    /// runs them all already answers 202 and restarts nothing
    /// (mcpByRestart).
    fn mcp_by_restart(&self, id: &str, info: &Info, servers: Vec<McpServer>) -> Response {
        if rush_host::read_config(id).is_ok_and(|c| !c.adds_mcp(&servers)) {
            return Response::new(202, Vec::new());
        }
        if info.quiet() {
            return match self.restarter()(id, &servers) {
                Ok(()) => Response::new(202, Vec::new()),
                Err(e) => fail(502, &e),
            };
        }
        self.restart_when_quiet(id, servers);
        fail(
            409,
            "the session's host is from before mcp ops: it is restarted with the servers when its turn has ended",
        )
    }

    /// What restarts a host with MCP servers: restart_mcp, else the
    /// installed rush's.
    fn restarter(&self) -> RestartMcpFn {
        self.restart_mcp.clone().unwrap_or_else(|| {
            Arc::new(|id: &str, servers: &[McpServer]| {
                rush_host::restart_with_mcp(id, servers).map_err(|e| e.to_string())
            })
        })
    }

    /// Restarts session id's host from before mcp ops with servers once it
    /// is between turns, one wait a session: a later op's servers while one
    /// waits are left to the op after the restart, which the new host takes
    /// itself. A host that ends, or is current by then, is left
    /// (restartWhenQuiet).
    fn restart_when_quiet(&self, id: &str, servers: Vec<McpServer>) {
        if !self
            .quiet_restarts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_string())
        {
            return;
        }
        let (restart, waiting, poll) = (
            self.restarter(),
            self.quiet_restarts.clone(),
            self.quiet_poll,
        );
        let id = id.to_string();
        std::thread::spawn(move || {
            let w = rush_sys::fswait::Watcher::new();
            w.watch(&[rush_host::dir(&id)]);
            let end = std::time::Instant::now() + QUIET_WAIT_MOST;
            while std::time::Instant::now() < end {
                let Ok(info) = rush_host::read_info(&id) else {
                    break;
                };
                if !rush_host::host_alive(&info) || info.takes_mcp() {
                    break;
                }
                if info.quiet() {
                    let _ = restart(&id, &servers);
                    break;
                }
                // Its info changes as its turn ends; a look every poll at
                // most besides.
                w.wait(None, Some(poll));
            }
            waiting
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
        });
    }

    /// Passes a request for /m/<peer>/api/… on to that peer's serve, with
    /// the peer's token in place of the browser's cookie. Peers are
    /// remote.json's: a request can't name somewhere else to go.
    fn proxy(&self, r: &Request, name: &str) -> Response {
        let rest = r.path.strip_prefix(&format!("/m/{name}")).unwrap_or("");
        let Some(p) = self.config.peer(name).filter(|_| rest.starts_with("/api/")) else {
            return fail(404, "no such machine");
        };
        let mut url = format!("{}{rest}", p.url.trim_end_matches('/'));
        if !r.query.is_empty() {
            url.push('?');
            url.push_str(&r.query);
        }
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        let mut b = ureq::http::Request::builder()
            .method(r.method.as_str())
            .uri(&url);
        for (k, v) in &r.headers {
            if matches!(
                k.as_str(),
                "cookie"
                    | "origin"
                    | "authorization"
                    | "host"
                    | "connection"
                    | "content-length"
                    | "transfer-encoding"
                    | "keep-alive"
                    | "upgrade"
                    | "te"
                    | "trailer"
            ) {
                continue;
            }
            b = b.header(k.as_str(), v.as_str());
        }
        b = b.header("Authorization", format!("Bearer {}", p.token));
        let sent = match b.body(r.body.clone()) {
            Ok(req) => agent.run(req),
            Err(e) => return fail(502, &format!("{name} can't be reached: {e}")),
        };
        let res = match sent {
            Ok(res) => res,
            Err(e) => {
                return fail(
                    502,
                    &format!("{name} can't be reached: {}", go_dial_err(&e, &p.url)),
                );
            }
        };
        let status = res.status().as_u16();
        let mut headers = Vec::new();
        for (k, v) in res.headers() {
            let k = k.as_str();
            if matches!(
                k,
                "connection" | "content-length" | "transfer-encoding" | "keep-alive"
            ) {
                continue;
            }
            if let Ok(v) = v.to_str() {
                headers.push((k.to_string(), v.to_string()));
            }
        }
        let mut body = res.into_body().into_reader();
        let mut out = Response::stream(
            status,
            Box::new(move |w: &mut dyn Write| {
                let mut buf = [0u8; 16 << 10];
                while let Ok(n) = body.read(&mut buf) {
                    if n == 0 || w.write_all(&buf[..n]).is_err() {
                        return;
                    }
                }
            }),
        );
        out.headers = headers;
        out
    }

    /// A code that pairs a device, and where it opens it.
    fn pair(&self, _r: &Request) -> Response {
        let (code, until) = self.pairs.issue();
        let base = self.reached_at();
        let mut out = Pairing {
            code: code.clone(),
            base: base.clone(),
            expires: until,
            ..Pairing::default()
        };
        if !base.is_empty() {
            out.url = format!("{base}/#pair={code}");
        }
        if current().ssh {
            let listen = self.config.ssh_listen_or();
            let (mut host, mut port) = listen
                .rsplit_once(':')
                .map(|(h, p)| (h.to_string(), p.to_string()))
                .unwrap_or_default();
            if let Some(h) = url_hostname(&base).filter(|h| !h.is_empty()) {
                host = h;
                port = self.config.ssh_port_or().to_string();
            }
            out.ssh = format!("ssh -p {port} {host}");
            out.host_key = crate::sshkey::fingerprint();
        }
        write_json(&out)
    }

    /// The address phones reach this serve at: remote.json's origin, else
    /// the tailnet's name for it while it's reached over Tailscale.
    fn reached_at(&self) -> String {
        if !self.config.origin.is_empty() {
            return self.config.origin.trim_end_matches('/').to_string();
        }
        if current().reach != crate::config::REACH_TAILSCALE {
            return String::new();
        }
        crate::expose::tailnet_url(&self.config)
    }

    fn list_devices(&self) -> Response {
        let mut list = self.devs.all();
        for d in &mut list {
            d.token_hash.clear();
            d.live = self.live.count(&d.id);
        }
        // Go's nil list: null.
        write_json(&(!list.is_empty()).then_some(list))
    }

    fn revoke_device(&self, id: &str) -> Response {
        if !self.devs.revoke(id) {
            return fail(404, "no such device");
        }
        self.live.drop_device(id);
        write_json(&json!({}))
    }

    fn push_key(&self) -> Response {
        match &self.push {
            None => fail(404, "notifications aren't set up here"),
            Some(p) => write_json(&json!({ "key": p.public_key() })),
        }
    }

    fn push_subscribe(&self, r: &Request) -> Response {
        let Some(p) = &self.push else {
            return fail(404, "notifications aren't set up here");
        };
        let sub = match read_json::<Subscription>(r, 1 << 20) {
            Ok(s) => s,
            Err(e) => return fail(400, &e),
        };
        if let Err(e) = p.add(sub) {
            return fail(400, &e);
        }
        let p = p.clone();
        std::thread::spawn(move || {
            p.send(&Notice {
                title: "rush".into(),
                body: "Notifications are on.".into(),
                url: "/".into(),
                tag: "rush-on".into(),
            })
        });
        Response::new(204, Vec::new())
    }

    /// Streams a session as Server-Sent Events, each {"t":…,"e":…}: rush's
    /// neutral events, and info, answered, sent, error and reset of its
    /// own. A running host gives its replay then what happens; one that
    /// isn't running gives its saved transcript, and the stream picks the
    /// host up when something wakes it. Reading never wakes it. History
    /// starts with the transcript's newest turns, a cut with a cursor for
    /// the history route first when there are older ones, or with ?full=1
    /// all of it.
    fn events(&self, r: &Request, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let full = r.query_get("full").as_deref() == Some("1");
        let resume = r.query_get("resume").as_deref() == Some("1");
        let tail = resume && !full && r.query_get("tail").as_deref() == Some("1");
        let mut after = if resume {
            r.header("last-event-id").to_owned()
        } else {
            String::new()
        };
        let (id, ctx, reg) = (id.to_string(), r.ctx.clone(), self.reg.clone());
        let mut resp = Response::stream(
            200,
            Box::new(move |w: &mut dyn Write| {
                let send =
                    |w: &mut dyn Write, t: &str, e: &Value| -> bool { sse(w, Some(&tagged(t, e))) };
                // The info the transcript was shown with.
                let mut shown: Option<Time> = None;
                let mut n = 0u64;
                loop {
                    let info = match rush_host::read_info(&id) {
                        Ok(i) => i,
                        Err(e) => {
                            send(w, "error", &json!({ "Error": e.to_string() }));
                            return;
                        }
                    };
                    if rush_host::host_alive(&info) {
                        if let Ok(c) = rush_host::Client::dial(&id) {
                            let mut replay = Replay::begin(w, resume, &after, tail);
                            if resume {
                                // The bundled web app's checkpointed stream (?resume=1).
                                if !info.replay_from.is_zero() {
                                    history_events(
                                        &reg,
                                        &info,
                                        info.replay_from,
                                        full,
                                        &mut |t, b| {
                                            replay.event(w, t, &b);
                                        },
                                    );
                                }
                            } else {
                                let mut emit = |b: Vec<u8>| {
                                    sse(w, Some(&b));
                                };
                                let from = ring_from(&info);
                                if from.is_zero() {
                                    // The ring holds the whole conversation.
                                } else if full {
                                    send_history(&reg, &info, from, full, &mut emit);
                                } else {
                                    send_file_tail(&reg, &info, from, &mut emit);
                                }
                            }
                            let ok = pump(&ctx, &c, w, !full && !resume, &mut replay);
                            after = replay.last;
                            c.close();
                            if !ok || ctx.done() {
                                return;
                            }
                            shown = None;
                        }
                    } else {
                        // Polls the info file each second while the host is down:
                        // the bundled web app's checkpointed stream (?resume=1),
                        // or the catch-up every other client reads.
                        if resume {
                            if shown.is_none_or(|s| s != info.updated_at) {
                                let mut replay = Replay::begin(w, true, &after, tail);
                                let data = serde_json::to_value(&info).unwrap_or(Value::Null);
                                history_events(&reg, &info, Time::default(), full, &mut |t, b| {
                                    replay.event(w, t, &b);
                                });
                                if !replay.finish(w) || !send(w, "info", &data) {
                                    return;
                                }
                                after = replay.last;
                                shown = Some(info.updated_at);
                            } else if n.is_multiple_of(15) && !sse(w, None) {
                                return;
                            }
                        } else {
                            let updated = if info.updated_at.is_zero() {
                                Time::from_unix(1, 0)
                            } else {
                                info.updated_at
                            };
                            let info_v = serde_json::to_value(&info).unwrap_or(Value::Null);
                            match stopped_update(shown, updated, full) {
                                Catchup::Whole => {
                                    send(w, "reset", &Value::Null);
                                    send(w, "info", &info_v);
                                    // Its slash commands, as its agent last listed them.
                                    if let Some(list) = rush_host::commands::read_commands(&id)
                                        && let Ok(b) =
                                            event::marshal(&Event::Commands(event::Commands {
                                                list,
                                            }))
                                    {
                                        sse(w, Some(b.as_bytes()));
                                    }
                                    let mut emit = |b: Vec<u8>| {
                                        sse(w, Some(&b));
                                    };
                                    if full {
                                        send_history(&reg, &info, Time::default(), full, &mut emit);
                                    } else {
                                        send_file_tail(&reg, &info, Time::default(), &mut emit);
                                    }
                                    if !full && !sse(w, Some(&synced_frame())) {
                                        return;
                                    }
                                }
                                Catchup::Info => {
                                    send(w, "info", &info_v);
                                }
                                Catchup::Nothing => {
                                    if n.is_multiple_of(15) && !sse(w, None) {
                                        return;
                                    }
                                }
                            }
                            shown = Some(updated);
                        }
                    }
                    n += 1;
                    if !ctx.sleep(Duration::from_secs(1)) {
                        return;
                    }
                }
            }),
        );
        sse_headers(&mut resp);
        resp
    }

    /// One page of a session's history before a cursor, newest last: what
    /// the stream's "cut" points at, for the app to pull older turns as
    /// you scroll up. A cursor names where paging began — a transcript
    /// length, so what's appended later doesn't move a page — and the
    /// line the last page reached; with none, paging begins now. An
    /// adapter that can't read a window pages by count instead. A
    /// transcript rewritten shorter answers reset.
    fn page_history(&self, r: &Request, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let limit = r
            .query_get("limit")
            .and_then(|l| l.trim().parse::<usize>().ok())
            .unwrap_or(300)
            .clamp(1, 1000);
        let empty = || write_json(&json!({ "events": [], "more": false }));
        let Ok(info) = rush_host::read_info(id) else {
            return empty();
        };
        let cur = r.query_get("cursor");
        if let Some(end) = cur.as_deref().and_then(|c| c.strip_prefix("replay-")) {
            if end.len() != 32 || !end.bytes().all(|b| b.is_ascii_hexdigit()) {
                return fail(400, "bad cursor");
            }
            if let Some(page) = self.replay_page(&info, end, limit) {
                return page;
            }
            // The ring rolled over or the host went to sleep. Fall back
            // to the transcript, where the browser deduplicates the seam.
            return self.transcript_page(&info, None, limit);
        }
        self.transcript_page(&info, cur.as_deref(), limit)
    }

    // Replay cursors name the last omitted record. Read up to it on the
    // machine, without copying the entire ring to the phone or storing it
    // between requests. Appends after that point cannot shift a page.
    fn replay_page(&self, info: &Info, end: &str, limit: usize) -> Option<Response> {
        let mut page = BrowserPage::default();
        let mut hash = Sha256::new();
        let mut found = false;
        let live = rush_host::alive(info.host_pid);
        if !live || !info.replay_from.is_zero() {
            let before = if live {
                info.replay_from
            } else {
                Time::default()
            };
            history_events(&self.reg, info, before, false, &mut |t, b| {
                if !found {
                    found = page.scan(&mut hash, end, limit, t, b);
                }
            });
        }
        if live && !found {
            let c = rush_host::Client::dial(&info.id).ok()?;
            while let Ok(l) = c.lines.recv_timeout(Duration::from_secs(5)) {
                if let Some((t, b)) = wire_event(&l) {
                    if t == "info" {
                        break;
                    }
                    found = page.scan(&mut hash, end, limit, t, b);
                    if found {
                        break;
                    }
                }
            }
        }
        found.then(|| page.json())
    }

    fn transcript_page(&self, info: &Info, cur: Option<&str>, limit: usize) -> Response {
        let empty = || write_json(&json!({ "events": [], "more": false }));
        let Some((a, s)) = agent_session(&self.reg, info) else {
            return empty();
        };
        if let Some(w) = a.history_window()
            && !s.transcript.is_empty()
        {
            // The byte cursor: <end>-<at>, the transcript's length where
            // paging began and the line to read down to.
            let size = std::fs::metadata(&s.transcript)
                .map(|m| m.len())
                .unwrap_or(0);
            let (end, at) = match cur {
                None => (size, size),
                Some(c) => match parse_cursor(c) {
                    Some(x) if x.1 <= x.0 => x,
                    _ => return fail(400, "bad cursor"),
                },
            };
            if end > size {
                return write_json(&json!({ "reset": true, "events": [], "more": false }));
            }
            let at = at.min(size);
            let mut window: u64 = 4 << 20;
            let (groups, from) = loop {
                let from = at.saturating_sub(window);
                let g = match w.history_window(&s, from, at) {
                    Ok(g) => g,
                    Err(_) => return empty(),
                };
                let n: usize = g.iter().map(|(_, evs)| evs.len()).sum();
                if n > limit || from == 0 {
                    break (g, from);
                }
                window = window.saturating_mul(16);
            };
            let n: usize = groups.iter().map(|(_, evs)| evs.len()).sum();
            let mut cut = n.saturating_sub(limit);
            // The line the page's first event starts at. When it's the
            // first line the read reached, the page takes that line whole
            // rather than over it: a cursor can't reach inside a line.
            let mut at0 = at;
            let mut seen = 0usize;
            for (o, evs) in &groups {
                if seen + evs.len() > cut {
                    at0 = *o;
                    break;
                }
                seen += evs.len();
            }
            if at0 == 0 {
                cut = 0;
            }
            let more = !(from == 0 && cut == 0);
            page_json(&groups, cut, &format!("{end}-{at0}"), more)
        } else if let Some(hr) = a.history_reader() {
            // The count cursor: <drop>, how many of the newest events the
            // pages so far have covered. Numbered from the end, so a read
            // capped to what a page needs stays put; what's appended
            // while paging moves a page of these adapters' sessions.
            let drop = match cur {
                None => 0,
                Some(c) => match c.trim().parse::<usize>() {
                    Ok(n) => n,
                    Err(_) => return fail(400, "bad cursor"),
                },
            };
            let mut keep: VecDeque<Event> = VecDeque::new();
            let mut below = false;
            let ok = hr
                .history(&s, 0, rush_core::adapter::SLICE, &mut |slice| {
                    for ev in slice {
                        keep.push_back(ev);
                        if keep.len() > drop.saturating_add(limit) {
                            keep.pop_front();
                            below = true;
                        }
                    }
                    true
                })
                .is_ok();
            if !ok {
                return empty();
            }
            let page = keep.len().saturating_sub(drop);
            let groups = vec![(0u64, keep.into_iter().take(page).collect::<Vec<Event>>())];
            page_json(&groups, 0, &format!("{}", drop + page), below)
        } else {
            empty()
        }
    }

    /// The session's numbers at a glance — the TUI's Overview view: its
    /// turns and what each cost on which model, its tools, its context
    /// window and its cache, read from its whole transcript through its
    /// adapter.
    fn overview(&self, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let Ok(info) = rush_host::read_info(id) else {
            return fail(404, "no such session");
        };
        let Some((a, s)) = agent_session(&self.reg, &info) else {
            return write_json(&json!({}));
        };
        let empty = || write_json(&json!({}));
        let Some(hr) = a.history_reader() else {
            return empty();
        };
        let Ok(evs) = read_history(hr, &s, 0) else {
            return empty();
        };
        let mut sess = rush_convo::Session::new();
        for ev in &evs {
            sess.apply(ev, 0);
        }
        // What each turn cost (the Overview's bars): its requests priced,
        // or its own total where the agent said one.
        let mut turn_costs = vec![0.0; sess.turns.len()];
        let mut ti = 0;
        for rq in &sess.requests {
            while ti + 1 < sess.turns.len() && rq.at >= sess.turns[ti + 1].start {
                ti += 1;
            }
            if ti < sess.turns.len()
                && let Some(p) = a.pricer()
                && let Some(c) = p.cost(&rq.model, &rq.usage)
            {
                turn_costs[ti] += c;
            }
        }
        let (mut input, mut output, mut cache_read, mut cache_write) = (0, 0, 0, 0);
        for rq in &sess.requests {
            input += rq.usage.input;
            output += rq.usage.output;
            cache_read += rq.usage.cache_read;
            cache_write += rq.usage.cache_write_5m + rq.usage.cache_write_1h;
        }
        let mut cost = 0.0;
        let mut models: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
        let mut working = 0;
        for (i, t) in sess.turns.iter().enumerate() {
            if t.cost > 0.0 {
                turn_costs[i] = t.cost;
            }
            cost += turn_costs[i];
            if !t.model.is_empty() {
                *models.entry(t.model.to_string()).or_default() += turn_costs[i];
            }
            working += (t.end - t.start).max(0);
        }
        let mut tools: Vec<(&str, f64, u32, u32)> = sess
            .tools
            .iter()
            .map(|(n, s)| (n.as_ref(), s.time as f64 / 1000.0, s.calls, s.failed))
            .collect();
        tools.sort_by(|x, y| y.2.cmp(&x.2).then(x.0.cmp(y.0)));
        // A transcript that doesn't say its window (Claude Code's) has the
        // one its agent runs the model with, as the TUI's bar does
        // (Rust-only).
        let model = if sess.model.is_empty() {
            info.model.as_str()
        } else {
            sess.model.as_ref()
        };
        let window = if sess.window > 0 || model.is_empty() {
            sess.window
        } else {
            self.reg.context_window(&info.kind, model)
        };
        write_json(&json!({
            "model": sess.model,
            "cwd": if sess.cwd.is_empty() { info.cwd.clone() } else { sess.cwd.clone() },
            "version": sess.version,
            "ntools": sess.ntools,
            "mcp": sess.mcp.iter().map(|m| m.name.clone()).collect::<Vec<_>>(),
            "turns": sess.turns.len(),
            "cost": cost,
            "turnCosts": turn_costs,
            "workingMs": working,
            "context": sess.context,
            "window": window,
            "input": input, "output": output,
            "cacheRead": cache_read, "cacheWrite": cache_write,
            "tools": tools.iter().map(|(n, s, c, f)| json!({
                "name": n, "secs": s, "calls": c, "failed": f
            })).collect::<Vec<_>>(),
            "models": models,
            "first": sess.first, "last": sess.last,
        }))
    }

    /// Claude sidechains, native child threads and sessions hosted by
    /// rush (including a different agent started through run_agent).
    fn subagents(&self, id: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let Ok(info) = rush_host::read_info(id) else {
            return write_json(&json!({ "subagents": [] }));
        };
        let mut out = Vec::new();
        if let Some((a, s)) = agent_session(&self.reg, &info) {
            if !s.transcript.is_empty() {
                for sa in rush_convo::list_subagents(&s.transcript) {
                    out.push(json!({
                        "id": sa.id, "type": sa.typ, "description": sa.description,
                        "model": sa.model, "depth": sa.depth, "toolUseId": sa.tool_use_id,
                        "born": sa.born, "modified": sa.modified, "size": sa.size,
                        "activity": last_said(&sa.path),
                    }));
                }
            }
            if let Some(finder) = a.child_finder() {
                for mut child in finder.children(&s.profile, &s.id) {
                    let mut activity = String::new();
                    if let Some(reader) = a.tail_reader()
                        && let Ok((events, _)) = reader.history_tail(&child, 64 << 10)
                    {
                        for ev in events {
                            match ev {
                                Event::Init(i) if !i.model.is_empty() => child.model = i.model,
                                Event::Message(m) if m.role == "assistant" => {
                                    if !m.model.is_empty() {
                                        child.model = m.model;
                                    }
                                    for p in m.parts {
                                        if p.kind == event::PartKind::Text
                                            && !p.text.trim().is_empty()
                                        {
                                            activity = p.text.trim().chars().take(200).collect();
                                        }
                                    }
                                    child.state.clear();
                                }
                                Event::TurnEnd(t) => {
                                    child.state =
                                        if t.err.is_empty() { "done" } else { "failed" }.into()
                                }
                                _ => {}
                            }
                        }
                    }
                    out.push(json!({
                        "id": child.id, "type": child.name, "description": child.detail,
                        "model": child.model, "state": child.state, "activity": activity,
                        "born": child.created_at, "modified": child.updated_at,
                    }));
                }
            }
        }
        for child in self
            .hosts()
            .iter()
            .filter(|c| c.meta.get("spawnedBy") == Some(&info.id))
        {
            out.push(json!({
                "id": format!("host-{}", child.id), "hosted": child.id,
                "toolUseId": child.meta.get("spawnStep"),
                "type": child.kind, "description": child.name, "model": child.model,
                "state": child.state, "activity": child.detail, "born": child.started_at.to_ms(),
                "modified": child.updated_at.to_ms(),
            }));
        }
        write_json(&json!({ "subagents": out }))
    }

    /// One subagent's own conversation: the last events of its transcript,
    /// read through the session's adapter, whose format it shares.
    fn subagent_history(&self, r: &Request, id: &str, sub: &str) -> Response {
        if !valid_id(id) {
            return fail(404, "no such session");
        }
        let empty = || write_json(&json!({ "events": [] }));
        let Ok(info) = rush_host::read_info(id) else {
            return fail(404, "no such session");
        };
        let Some((a, s)) = agent_session(&self.reg, &info) else {
            return empty();
        };
        // Resolve the id under this parent. A thread id supplied by a
        // browser is never itself a transcript path or a global lookup.
        let native = a.child_finder().and_then(|finder| {
            finder
                .children(&s.profile, &s.id)
                .into_iter()
                .find(|kid| kid.id == sub)
        });
        let ss = if let Some(child) = native {
            child
        } else if !s.transcript.is_empty()
            && let Some(sa) = rush_convo::list_subagents(&s.transcript)
                .into_iter()
                .find(|x| x.id == sub)
        {
            AgentSession {
                transcript: sa.path,
                ..AgentSession::default()
            }
        } else {
            return fail(404, "no such subagent");
        };
        let Some(hr) = a.history_reader() else {
            return empty();
        };
        let limit = r
            .query_get("limit")
            .and_then(|l| l.trim().parse::<usize>().ok())
            .unwrap_or(200)
            .clamp(1, 1000);
        let mut keep: VecDeque<Event> = VecDeque::new();
        let _ = hr.history(&ss, 0, rush_core::adapter::SLICE, &mut |slice| {
            for ev in slice {
                keep.push_back(ev);
                if keep.len() > limit {
                    keep.pop_front();
                }
            }
            true
        });
        let mut b = String::from("{\"events\":[");
        let mut first = true;
        for ev in &keep {
            if let Ok(e) = event::marshal(ev) {
                if !first {
                    b.push(',');
                }
                first = false;
                b.push_str(&e);
            }
        }
        b.push_str("]}");
        let mut x = Response::new(200, b.into_bytes());
        x.set("Content-Type", "application/json");
        x.set("Cache-Control", "no-store");
        x
    }

    /// The feed: rush's shared local board, the chirps agents post and you
    /// answer (rush feed list), whole threads with whether the feed is on
    /// to post to.
    fn feed_list(&self) -> Response {
        let home = rush_state::dir();
        let mut rows = rush_room::community::Feed::at(&home)
            .list()
            .unwrap_or_default();
        // chirps from before projects: their session says where
        for t in &mut rows {
            if t.author.project.is_empty() && !t.author.session_id.is_empty() {
                t.author.project = session_project(&home, &t.author.session_id);
            }
        }
        let threads: Vec<Value> = rows
            .iter()
            .filter_map(|t| serde_json::to_value(t).ok())
            .collect();
        write_json(&json!({ "threads": threads, "on": rush_room::community::on() }))
    }

    /// A post to the feed as you: a chirp, a reply on one, or resolving
    /// one (rush feed post/reply/resolve). Mentions are kept by their
    /// ids, as the CLI keeps them.
    fn feed_post(&self, r: &Request) -> Response {
        if !rush_room::community::on() {
            return fail(400, "the feed is off; the user turns it on with #feed on");
        }
        let p = match read_json::<FeedPost>(r, OP_MOST) {
            Ok(p) => p,
            Err(e) => return fail(400, &e),
        };
        let home = rush_state::dir();
        let you = rush_room::community::Author {
            name: "You".into(),
            ..Default::default()
        };
        let feed = rush_room::community::Feed::at(&home);
        let bad = rush_room::community::Error(
            "a chirp needs text; a reply or a resolve names its thread".into(),
        );
        let res = match p.op.as_str() {
            "post" if !p.text.trim().is_empty() => {
                let body = rush_room::handle::Names::from_home(&home).store(&p.text);
                let title = body.split('\n').next().unwrap_or("");
                feed.ask(&you, title, &body).map(|_| ())
            }
            "reply" if !p.id.is_empty() && !p.text.trim().is_empty() => {
                let body = rush_room::handle::Names::from_home(&home).store(&p.text);
                feed.reply(&p.id, &you, &body).map(|_| ())
            }
            "resolve" if !p.id.is_empty() => feed.resolve(&p.id, p.resolve).map(|_| ()),
            _ => Err(bad),
        };
        match res {
            Ok(()) => write_json(&json!({ "ok": true })),
            Err(e) => fail(400, &e.0),
        }
    }

    /// Serves on ln until ctx ends or serving fails, with notifications
    /// and what exposes it running beside it. Whichever way it ends, ctx
    /// is cancelled before waiting on them, so a failed server can't leave
    /// them up or hang its own shutdown.
    pub fn run(
        self: &Arc<Self>,
        ctx: &Ctx,
        ln: TcpListener,
        log: Log,
        sshd: Option<Up>,
    ) -> Result<(), String> {
        let ctx = ctx.child();
        let addr = ln.local_addr().map_err(|e| e.to_string())?;
        rush_events::log(
            "serve-started",
            fields(json!({ "addr": addr.to_string(), "machine": self.config.name })),
        );
        {
            let (s, c) = (self.clone(), ctx.clone());
            std::thread::Builder::new()
                .name("serve-watch".into())
                .spawn(move || s.watch(&c))
                .map_err(|e| e.to_string())?;
        }
        {
            let (cfg, c, l) = (self.config.clone(), ctx.clone(), log.clone());
            std::thread::Builder::new()
                .name("serve-attach".into())
                .spawn(move || crate::attach::attach_peers(&c, &cfg, &l))
                .map_err(|e| e.to_string())?;
        }
        let exposed = expose(&ctx, self.config.clone(), addr.port(), log.clone(), sshd);
        let r = http::serve(&ctx, ln, self.handler());
        ctx.cancel();
        let _ = exposed.join();
        rush_events::log("serve-stopped", serde_json::Map::new());
        if let Err(e) = &r {
            say(&log, &format!("rush serve: {e}\n"));
        }
        r.map_err(|e| e.to_string())
    }
}

/// A failed request to url as Go's net/http says it, for the commonest:
/// "dial tcp 127.0.0.1:9: connect: connection refused".
pub(crate) fn go_dial_err(e: &ureq::Error, url: &str) -> String {
    let refused =
        matches!(e, ureq::Error::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused);
    if !refused {
        return e.to_string();
    }
    let mut host = url_host(url).unwrap_or_default();
    if !host.contains(':') || host.ends_with(']') {
        host.push_str(if url.starts_with("https:") {
            ":443"
        } else {
            ":80"
        });
    }
    format!("dial tcp {host}: connect: connection refused")
}

/// Headers every response carries: no framing, no sniffing, and scripts
/// only from serve itself.
fn secure(r: &mut Response) {
    r.set(
        "Content-Security-Policy",
        "default-src 'self'; img-src 'self' data: blob:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    );
    r.set("X-Content-Type-Options", "nosniff");
    r.set("Referrer-Policy", "no-referrer");
}

fn logout(r: &Request) -> Response {
    let mut c = format!("{COOKIE}=; Path=/; Max-Age=0; HttpOnly");
    if is_https(r) {
        c.push_str("; Secure");
    }
    let mut resp = Response::new(204, Vec::new());
    resp.add("Set-Cookie", &c);
    resp
}

/// Whether the browser reached serve over HTTPS, itself or through what's
/// in front of it.
fn is_https(r: &Request) -> bool {
    r.tls || r.header("x-forwarded-proto") == "https"
}

/// The host:port of a URL.
pub(crate) fn url_host(u: &str) -> Option<String> {
    let (_, rest) = u.split_once("://")?;
    let h = rest.split(['/', '?', '#']).next()?;
    Some(h.rsplit_once('@').map_or(h, |(_, h)| h).to_string())
}

/// The host of a URL, without its port.
fn url_hostname(u: &str) -> Option<String> {
    let h = url_host(u)?;
    if let Some(v6) = h.strip_prefix('[') {
        return v6.split_once(']').map(|(a, _)| a.to_string());
    }
    Some(
        h.rsplit_once(':')
            .map_or(h.as_str(), |(a, _)| a)
            .to_string(),
    )
}

/// p with its links resolved, as git and Go's EvalSymlinks name folders.
pub(crate) fn real(p: &str) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| clean(Path::new(p)))
}

/// p made lexically clean, as Go's filepath.Clean.
pub(crate) fn clean(p: &Path) -> PathBuf {
    use std::path::Component;
    let mut out: Vec<String> = Vec::new();
    let abs = p.is_absolute();
    for c in p.components() {
        match c {
            Component::Normal(n) => out.push(n.to_string_lossy().into_owned()),
            Component::ParentDir => {
                if out.last().is_some_and(|l| l != "..") {
                    out.pop();
                } else if !abs {
                    out.push("..".into());
                }
            }
            _ => {}
        }
    }
    let s = out.join("/");
    PathBuf::from(if abs {
        format!("/{s}")
    } else if s.is_empty() {
        ".".into()
    } else {
        s
    })
}

/// Whether p is root or under it.
pub(crate) fn under(p: &Path, root: &Path) -> bool {
    let (p, root) = (clean(p), clean(root));
    p == root || p.starts_with(&root)
}

/// A session id with a session folder behind it.
pub(crate) fn valid_id(id: &str) -> bool {
    if id.is_empty() || id.contains(['/', '\\', '.']) {
        return false;
    }
    rush_host::root().join(id).is_dir()
}

/// The ops a remote client may send a host: answering, steering and
/// stopping its agent, its queue, going away and coming back, what it
/// waits on at a limit, and MCP servers to add (mcp, on the terms of a
/// start's). Rewinds, compacting and relogins work on files or accounts
/// the client has only on its own machine.
pub const REMOTE_OPS: [&str; 24] = [
    "send",
    "allow",
    "deny",
    "interrupt",
    "stop",
    "stop_task",
    "background",
    "model",
    "effort",
    "mode",
    "without",
    "mcp",
    "tell",
    "context",
    "limit",
    "away",
    "decisions_dismiss",
    "queue_edit",
    "queue_remove",
    "queue_move",
    "queue_merge",
    "queue_send",
    "queue_hold",
    "queue_separate",
];

/// The part of a host op a remote client may set: never a path on this
/// machine (images, exchanges) the agent would read.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RemoteOp {
    pub op: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub text: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub always: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<RawJson>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub interrupt: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mode: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub now: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub guide: bool,
    #[serde(skip_serializing_if = "is_zero")]
    pub index: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub was: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub to: i64,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "rush_core::wire::nullvec::deserialize"
    )]
    pub without: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub away: Option<Away>,
    /// An mcp op's servers by name, as a start's mcp.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp: BTreeMap<String, McpSpec>,
    /// A send's images as bytes: serve writes them to the session's
    /// scratch folder here, so no path ever crosses.
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "rush_core::wire::nullvec::deserialize"
    )]
    pub pictures: Vec<Picture>,
}

fn is_zero(n: &i64) -> bool {
    *n == 0
}

impl RemoteOp {
    fn to_op(&self) -> rush_host::Op {
        let mut o = rush_host::Op::named(&self.op);
        o.text = self.text.clone();
        o.id = self.id.clone();
        o.always = self.always;
        o.input = self.input.clone().filter(|r| r.get() != "null");
        o.message = self.message.clone();
        o.interrupt = self.interrupt;
        o.mode = self.mode.clone();
        o.model = self.model.clone();
        o.effort = self.effort.clone();
        o.now = self.now;
        o.guide = self.guide;
        // A remote client's send now of a queued message cuts into the
        // turn, as it did on the fork's Go (host.go:1855), on a harness
        // that steers too; guide is how it asks to steer it in instead.
        if o.op == "queue_send" && !o.guide {
            o.now = true;
        }
        o.index = self.index;
        o.was = self.was.clone();
        o.to = self.to;
        o.without = self.without.clone();
        o.away = self.away.clone();
        o
    }
}

/// One image sent with a message.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Picture {
    /// image/png, image/jpeg, image/gif or image/webp
    #[serde(rename = "type")]
    pub kind: String,
    /// base64 in JSON
    #[serde(serialize_with = "to_b64", deserialize_with = "b64")]
    pub data: Vec<u8>,
}

fn to_b64<S: serde::Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b))
}

fn b64<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
    let s: Option<String> = Option::deserialize(d)?;
    match s {
        None => Ok(Vec::new()),
        Some(s) => base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(serde::de::Error::custom),
    }
}

const PICTURES_MOST: usize = 8;
/// Before the host's own 5 MB check, which a png may pass as webp.
const PICTURE_MOST: usize = 20 << 20;
/// An op's whole body, its images base64 in it.
const OP_MOST: usize = 64 << 20;

/// Writes a send's pictures into session id's scratch folder; their paths.
fn save_pictures(id: &str, ps: &[Picture]) -> Result<Vec<String>, String> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    if ps.len() > PICTURES_MOST {
        return Err(format!("at most {PICTURES_MOST} images at once"));
    }
    let mut paths = Vec::new();
    for p in ps {
        let ext = match p.kind.as_str() {
            "image/png" => ".png",
            "image/jpeg" => ".jpg",
            "image/gif" => ".gif",
            "image/webp" => ".webp",
            _ => return Err(format!("{:?} isn't a png, jpeg, gif or webp image", p.kind)),
        };
        if p.data.is_empty() || p.data.len() > PICTURE_MOST {
            return Err(format!("an image must be under {} MB", PICTURE_MOST >> 20));
        }
        let dir = rush_host::tmp::temp_dir(id);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .map_err(|e| e.to_string())?;
        let path = dir.join(format!("remote-{}{ext}", hex(&rand_bytes(8))));
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| e.to_string())?;
        f.write_all(&p.data).map_err(|e| e.to_string())?;
        paths.push(path.to_string_lossy().into_owned());
    }
    Ok(paths)
}

/// What a stream sends a stopped host's client.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Catchup {
    /// reset, info, history and synced
    Whole,
    /// its info alone
    Info,
    Nothing,
}

/// What a stream sends a stopped host's client whose catch-up was shown
/// with the info of shown, now that its info file says updated: the whole
/// catch-up once, then only its info as that changes, as the fork's
/// resuming stream does (server.go:905-928). A stream of all of it
/// (?full=1) catches up whole each time, as before.
pub fn stopped_update(shown: Option<Time>, updated: Time, full: bool) -> Catchup {
    match shown {
        Some(s) if s == updated => Catchup::Nothing,
        Some(_) if !full => Catchup::Info,
        _ => Catchup::Whole,
    }
}

/// A synced frame: the client's catch-up is over. Its position is always
/// empty, so a client that would resume starts afresh (the fork's
/// resume.go:171, syncedFrame).
fn synced_frame() -> Vec<u8> {
    tagged("synced", &json!({ "position": "" }))
}

/// {"e":e,"t":t}, as Go writes the map.
fn tagged(t: &str, e: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "t": t, "e": e })).unwrap_or_default()
}

/// The stream's headers.
pub(crate) fn sse_headers(r: &mut Response) {
    r.set("Content-Type", "text/event-stream");
    r.set("Cache-Control", "no-store");
    r.set("X-Accel-Buffering", "no");
}

/// Writes one event, or with None a keepalive comment; false once the
/// client is gone.
pub(crate) fn sse(w: &mut dyn Write, data: Option<&[u8]>) -> bool {
    match data {
        None => w.write_all(b": \n\n").is_ok(),
        Some(d) => sse_data(w, None, d),
    }
}

// The HTTP writer flushes on every write. Send the id and payload in
// one frame so checkpointing adds no extra flushes.
fn sse_data(w: &mut dyn Write, id: Option<&str>, data: &[u8]) -> bool {
    let mut b = Vec::with_capacity(data.len() + 8 + id.map_or(0, |s| s.len() + 5));
    if let Some(id) = id {
        b.extend_from_slice(b"id: ");
        b.extend_from_slice(id.as_bytes());
        b.push(b'\n');
    }
    b.extend_from_slice(b"data: ");
    b.extend_from_slice(data);
    b.extend_from_slice(b"\n\n");
    w.write_all(&b).is_ok()
}

const BROWSER_RECORDS: usize = 80;
const BROWSER_BYTES: usize = 256 << 10;

fn checkpoint(hash: &mut Sha256, kind: &str, data: &[u8]) -> Option<String> {
    if !matches!(kind, "message" | "turn_end" | "sent") {
        return None;
    }
    hash.update((data.len() as u64).to_be_bytes());
    hash.update(data);
    Some(hex(&hash.clone().finalize()[..16]))
}

/// One page of the host ring and the saved transcript together. Keep
/// the newest record even if it alone is larger than the byte budget.
/// The digest still covers the full prefix, so an ordinary reconnect
/// can continue across the boundary of the page first shown.
#[derive(Default)]
struct BrowserPage {
    records: VecDeque<(String, Vec<u8>)>,
    bytes: usize,
    cursor: String,
    more: bool,
    // The latest plan, open questions and current tasks survive the
    // window. Keep their order relative to the messages they update.
    state: BTreeMap<(String, String), (usize, usize, Vec<u8>)>,
    sequence: usize,
    position: usize,
    partial: String,
}

impl BrowserPage {
    fn cut(&mut self, data: &[u8]) {
        self.more = true;
        if let Ok(v) = serde_json::from_slice::<Value>(data)
            && let Some(cursor) = v["e"]["cursor"].as_str()
        {
            self.cursor = cursor.to_owned();
        }
    }

    fn scan(&mut self, hash: &mut Sha256, end: &str, limit: usize, t: &str, data: Vec<u8>) -> bool {
        if t == "cut" {
            self.cut(&data);
        }
        let Some(id) = checkpoint(hash, t, &data) else {
            return false;
        };
        let found = id == end;
        self.push_record(id, data, limit);
        found
    }

    fn push_record(&mut self, id: String, data: Vec<u8>, limit: usize) {
        self.partial.clear();
        self.bytes += data.len();
        self.position += 1;
        self.records.push_back((id, data));
        while self.records.len() > 1 && (self.records.len() > limit || self.bytes > BROWSER_BYTES) {
            let (id, data) = self.records.pop_front().unwrap();
            self.bytes -= data.len();
            self.cursor = format!("replay-{id}");
            self.more = true;
        }
    }

    fn state(&mut self, t: &str, data: &[u8]) {
        let key = match t {
            "cut" => {
                self.cut(data);
                return;
            }
            "delta" => {
                if let Ok(Event::Delta(d)) = event::unmarshal(data)
                    && d.kind == event::PartKind::Text
                {
                    self.partial.push_str(&d.text);
                }
                return;
            }
            "plan" | "background" | "error" => (t.to_owned(), String::new()),
            "question" | "approval" | "answered" | "approval_cancelled" | "task_started"
            | "task_updated" | "task_progress" | "task_done" | "call_updated" => {
                let Ok(v) = serde_json::from_slice::<Value>(data) else {
                    return;
                };
                let e = &v["e"];
                let id = e["ID"]
                    .as_str()
                    .or_else(|| e["Call"]["ID"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                match t {
                    "question" | "approval" => ("ask".into(), id),
                    "answered" | "approval_cancelled" => {
                        self.state.remove(&("ask".into(), id));
                        return;
                    }
                    "task_started" => {
                        self.state.remove(&("task_progress".into(), id.clone()));
                        self.state.remove(&("task_updated".into(), id.clone()));
                        (t.to_owned(), id)
                    }
                    "task_done" => ("task_updated".into(), id),
                    _ => (t.to_owned(), id),
                }
            }
            _ => return, // stamps, archived exchanges and other events the browser never draws
        };
        self.sequence += 1;
        self.state
            .insert(key, (self.position, self.sequence, data.to_vec()));
    }

    fn send(self, w: &mut dyn Write) -> bool {
        if self.more && !sse(w, Some(&tagged("cut", &json!({"cursor":self.cursor})))) {
            return false;
        }
        let first = self.position - self.records.len();
        let mut state: Vec<_> = self
            .state
            .into_iter()
            .filter_map(|((kind, _), (pos, seq, data))| {
                if pos < first && matches!(kind.as_str(), "call_updated" | "error") {
                    return None;
                }
                Some((pos, seq, data))
            })
            .collect();
        state.sort_by_key(|(_, seq, _)| *seq);
        let mut state = state.into_iter().peekable();
        for (n, (id, b)) in self.records.into_iter().enumerate() {
            while state.peek().is_some_and(|(pos, _, _)| *pos <= first + n) {
                if !sse(w, Some(&state.next().unwrap().2)) {
                    return false;
                }
            }
            if !sse_data(w, Some(&id), &b) {
                return false;
            }
        }
        for (_, _, b) in state {
            if !sse(w, Some(&b)) {
                return false;
            }
        }
        self.partial.is_empty()
            || sse(
                w,
                Some(&tagged("delta", &json!({"Kind":0,"Text":self.partial}))),
            )
    }

    fn json(self) -> Response {
        let events: Vec<Value> = self
            .records
            .into_iter()
            .filter_map(|(_, b)| serde_json::from_slice(&b).ok())
            .collect();
        write_json(&json!({"events":events, "more":self.more, "cursor":self.cursor}))
    }
}

/// Browser SSE checkpoints. A host drops deltas as each message settles
/// and sends fresh info after its ring. Hash the durable conversation in
/// order, including repeated identical messages, independent of those
/// temporary lines. Never buffer the ring or trust an offset from a client.
struct Replay {
    enabled: bool,
    replaying: bool,
    after: String,
    last: String,
    hash: Sha256,
    page: Option<BrowserPage>,
    failed: bool,
}

impl Replay {
    fn begin(w: &mut dyn Write, enabled: bool, after: &str, tail: bool) -> Self {
        let failed = after.is_empty()
            && !sse(
                w,
                Some(if enabled {
                    br#"{"t":"reset","e":{"replay":true}}"#
                } else {
                    br#"{"e":null,"t":"reset"}"#
                }),
            );
        Self {
            enabled,
            replaying: true,
            after: after.into(),
            last: String::new(),
            hash: Sha256::new(),
            page: (tail && after.is_empty()).then(BrowserPage::default),
            failed,
        }
    }

    fn event(&mut self, w: &mut dyn Write, t: &str, data: &[u8]) -> bool {
        if self.failed {
            return false;
        }
        if !self.enabled {
            self.failed = !sse(w, Some(data));
            return !self.failed;
        }
        let id = checkpoint(&mut self.hash, t, data);
        let checkpoint = id.is_some();
        if let Some(id) = id {
            self.last = id;
        }
        if let Some(page) = self.page.as_mut() {
            if checkpoint {
                page.push_record(self.last.clone(), data.to_vec(), BROWSER_RECORDS);
            } else {
                page.state(t, data);
            }
            return true;
        }
        if !self.after.is_empty() {
            if checkpoint && self.last == self.after {
                self.after.clear();
                self.failed = !sse(w, Some(br#"{"t":"resume"}"#));
            }
        } else {
            self.failed = !sse_data(w, checkpoint.then_some(self.last.as_str()), data);
        }
        !self.failed
    }

    fn finish(&mut self, w: &mut dyn Write) -> bool {
        if self.failed {
            return false;
        }
        if !self.enabled || !self.replaying {
            return true;
        }
        self.replaying = false;
        if !self.after.is_empty() {
            // A rewrite or rolling window changed the prefix. Ask for a
            // fresh snapshot, clearing EventSource's automatic cursor.
            sse_data(w, Some(""), br#"{"t":"restart"}"#);
            return false;
        }
        if let Some(page) = self.page.take()
            && !page.send(w)
        {
            return false;
        }
        sse(w, Some(br#"{"t":"ready"}"#))
    }
}

/// Passes a host's lines on as events until the host or the client goes;
/// false is the client gone. With sync, synced follows the first info,
/// the end of the host's replay (the fork's server.go:994, pump).
fn pump(
    ctx: &Ctx,
    c: &rush_host::Client,
    w: &mut dyn Write,
    mut sync: bool,
    replay: &mut Replay,
) -> bool {
    use std::sync::mpsc::RecvTimeoutError;
    let keep = Duration::from_secs(15);
    let mut last = std::time::Instant::now();
    loop {
        if ctx.done() {
            return false;
        }
        // Waits a second at a time, to see the end.
        match c.lines.recv_timeout(Duration::from_secs(1)) {
            Ok(l) => {
                if let Some((t, b)) = wire_event(&l) {
                    // write_client ends the initial replay with its info.
                    if t == "info" && !replay.finish(w) {
                        return false;
                    }
                    if !replay.event(w, t, &b) {
                        return false;
                    }
                }
                if sync && matches!(rush_host::decode(&l), Ok(rush_host::lines::Line::Info(_))) {
                    sync = false;
                    if !sse(w, Some(&synced_frame())) {
                        return false;
                    }
                }
            }
            Err(RecvTimeoutError::Disconnected) => return true,
            Err(RecvTimeoutError::Timeout) => {}
        }
        if last.elapsed() >= keep {
            last = std::time::Instant::now();
            if !sse(w, None) {
                return false;
            }
        }
    }
}

/// A host's line as the web app reads it, None for what it has no use for.
pub fn wire_line(l: &[u8]) -> Option<Vec<u8>> {
    wire_event(l).map(|(_, bytes)| bytes)
}

fn wire_event(l: &[u8]) -> Option<(&'static str, Vec<u8>)> {
    use rush_host::lines::Line;
    let (t, e) = match rush_host::decode(l).ok()? {
        Line::Event(ev) => return Some((ev.name()?, event::marshal(&ev).ok()?.into_bytes())),
        Line::Info(i) => ("info", serde_json::to_value(&*i).ok()?),
        Line::Answered(id) => ("answered", json!({ "ID": id })),
        Line::Error(e) => ("error", json!({ "Error": e })),
        Line::Sent(s) => (
            "sent",
            json!({
                "Exchange": s.exchange,
                "Text": s.text,
                "Images": if s.images.is_empty() { Value::Null } else { json!(s.images) },
            }),
        ),
        Line::Stamp(t) => ("stamp", json!({ "At": t })),
        Line::Commands(list) => {
            let ev = Event::Commands(event::Commands { list });
            return Some((ev.name()?, event::marshal(&ev).ok()?.into_bytes()));
        }
        _ => return None,
    };
    Some((t, tagged(t, &e)))
}

/// How many of a transcript's last events a stream starts with, and how
/// many when asked for all of it.
pub const HISTORY_MOST: usize = 600;
pub const FULL_MOST: usize = 50_000;

/// A paging cursor <end>-<at>: two lengths, the second no greater.
fn parse_cursor(c: &str) -> Option<(u64, u64)> {
    let (end, at) = c.trim().split_once('-')?;
    let (end, at) = (end.parse::<u64>().ok()?, at.parse::<u64>().ok()?);
    (at <= end).then_some((end, at))
}

/// The answer of a page: its events as the wire's own {"t":…,"e":…}, the
/// first cut of them skipped, with the next cursor and whether there's
/// more before it.
fn page_json(groups: &[(u64, Vec<Event>)], cut: usize, cursor: &str, more: bool) -> Response {
    let mut b = String::from("{\"events\":[");
    let mut skipped = 0usize;
    let mut first = true;
    for (_, evs) in groups {
        for ev in evs {
            if skipped < cut {
                skipped += 1;
                continue;
            }
            if let Ok(e) = event::marshal(ev) {
                if !first {
                    b.push(',');
                }
                first = false;
                b.push_str(&e);
            }
        }
    }
    b.push_str(&format!("],\"more\":{more},\"cursor\":{cursor:?}}}"));
    let mut r = Response::new(200, b.into_bytes());
    r.set("Content-Type", "application/json");
    r.set("Cache-Control", "no-store");
    r
}

/// What a subagent last said: the text of its transcript's last assistant
/// line, kept short. Subagents' transcripts are Claude Code's own
/// sidechain files, which is where these are read from.
fn last_said(path: &str) -> String {
    use std::os::unix::fs::FileExt;
    let Ok(f) = std::fs::File::open(path) else {
        return String::new();
    };
    let size = f.metadata().map_or(0, |m| m.len());
    let from = size.saturating_sub(64 << 10);
    let mut b = vec![0u8; (size - from) as usize];
    if f.read_at(&mut b, from).is_err() {
        return String::new();
    }
    let start = if from == 0 {
        0
    } else {
        b.iter()
            .position(|&c| c == b'\n')
            .map_or(b.len(), |i| i + 1)
    };
    for line in b[start..].rsplit(|&c| c == b'\n') {
        let Ok(v) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        if v["type"] != "assistant" {
            continue;
        }
        for p in v["message"]["content"].as_array().into_iter().flatten() {
            if p["type"] == "text"
                && let Some(t) = p["text"].as_str()
                && !t.trim().is_empty()
            {
                return t.trim().chars().take(200).collect();
            }
        }
    }
    String::new()
}

/// A post to the feed as you (feed_post).
#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct FeedPost {
    op: String,
    text: String,
    /// The thread a reply or a resolve names.
    id: String,
    resolve: bool,
}

/// A session's project, as the feed names one: the main checkout its
/// folder is in. "" when its config has gone.
fn session_project(home: &std::path::Path, id: &str) -> String {
    if id.is_empty() || id.contains(['/', '\\', '\0']) || id == "." || id == ".." {
        return String::new();
    }
    let cwd = std::fs::read(home.join("sessions").join(id).join("config.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v["cwd"].as_str().map(String::from))
        .unwrap_or_default();
    if cwd.is_empty() {
        String::new()
    } else {
        rush_room::feed::main_checkout(&cwd)
    }
}

/// Sends what a session's transcript holds from before before (all of it
/// when zero): its last HISTORY_MOST events, or with full the whole
/// transcript up to FULL_MOST, and what its subagents said since the first
/// of them (subreplay). A "cut" says there's more before.
pub fn send_history(
    reg: &Registry,
    info: &Info,
    before: Time,
    full: bool,
    emit: &mut dyn FnMut(Vec<u8>),
) {
    // A bare cut, as before history_events gave count-based tails a
    // cursor for the bundled web app.
    history_events(reg, info, before, full, &mut |t, b| {
        if t == "cut" {
            emit(br#"{"t":"cut"}"#.to_vec());
        } else {
            emit(b);
        }
    })
}

/// A frame's "t", the event's name.
fn frame_kind(b: &[u8]) -> String {
    #[derive(Deserialize)]
    struct Tagged {
        #[serde(default)]
        t: String,
    }
    serde_json::from_slice::<Tagged>(b)
        .map(|f| f.t)
        .unwrap_or_default()
}

fn history_events(
    reg: &Registry,
    info: &Info,
    before: Time,
    full: bool,
    emit: &mut dyn FnMut(&str, Vec<u8>),
) {
    let Some((a, s)) = agent_session(reg, info) else {
        return;
    };
    const TAIL_BYTES: i64 = 4 << 20;
    let most = if full { FULL_MOST } else { HISTORY_MOST };
    if let Some(r) = crate::subreplay::read(&*a, &s, before.to_ms()) {
        // With what its subagents said, among its newest events.
        let (frames, cut) = crate::subreplay::newest(&r, most);
        if frames.is_empty() {
            return;
        }
        if cut {
            emit("cut", br#"{"t":"cut"}"#.to_vec());
        }
        for b in frames {
            emit(&frame_kind(&b), b);
        }
        return;
    }
    let (evs, mut cut): (Vec<Event>, bool) = if let Some(tb) = a.history_tail_before_reader()
        && !before.is_zero()
        && !full
    {
        match tb.history_tail_before(&s, TAIL_BYTES, before.to_ms()) {
            Ok(x) => x,
            Err(_) => return,
        }
    } else if let Some(tr) = a.tail_reader()
        && before.is_zero()
        && !full
    {
        match tr.history_tail(&s, TAIL_BYTES) {
            Ok(x) => x,
            Err(_) => return,
        }
    } else if let Some(hr) = a.history_reader() {
        // Keeps only the end, a slice at a time.
        let mut keep: VecDeque<Event> = VecDeque::new();
        let mut dropped = false;
        let r = hr.history(
            &s,
            before.to_ms(),
            rush_core::adapter::SLICE,
            &mut |slice| {
                for ev in slice {
                    keep.push_back(ev);
                    if keep.len() > most {
                        keep.pop_front();
                        dropped = true;
                    }
                }
                true
            },
        );
        if r.is_err() {
            return;
        }
        (keep.into_iter().collect(), dropped)
    } else {
        return;
    };
    if evs.is_empty() {
        return;
    }
    let mut evs = if evs.len() > most {
        cut = true;
        evs[evs.len() - most..].to_vec()
    } else {
        evs
    };
    crate::yours::mark(&mut evs);
    if cut {
        // A saved count-based transcript can continue directly above
        // this tail. Starting again at zero would repeat id-less lines.
        if before.is_zero() && (a.history_window().is_none() || s.transcript.is_empty()) {
            emit(
                "cut",
                tagged("cut", &json!({"cursor": evs.len().to_string()})),
            );
        } else {
            emit("cut", br#"{"t":"cut"}"#.to_vec());
        }
    }
    for ev in &evs {
        if let Ok(b) = event::marshal(ev) {
            emit(ev.name().unwrap_or_default(), b.into_bytes());
        }
    }
}

/// The agent of a session's host, and the session as it reads its
/// transcript: in the account's home the host's config names, at the
/// transcript found for it. None when this rush doesn't know the agent.
pub(crate) fn agent_session(reg: &Registry, info: &Info) -> Option<(AdapterRef, AgentSession)> {
    let kind = migrated(&info.kind);
    let a = reg.get(kind.as_str())?;
    let mut p = Profile {
        kind: kind.clone(),
        ..Profile::default()
    };
    if let Ok(cfg) = rush_host::read_config(&info.id) {
        p.dir = cfg.account.dir;
    }
    let transcript = reg.find_transcript(kind.as_str(), &p, &info.cwd, &info.session_id);
    let s = AgentSession {
        id: info.session_id.clone(),
        name: info.name.clone(),
        cwd: info.cwd.clone(),
        profile: p,
        transcript,
        ..AgentSession::default()
    };
    Some((a, s))
}

/// Reads the body as JSON, at most most bytes.
pub(crate) fn read_json<T: for<'de> Deserialize<'de>>(
    r: &Request,
    most: usize,
) -> Result<T, String> {
    if r.body.len() > most {
        return Err("that's too big to send".into());
    }
    serde_json::from_slice(&r.body).map_err(|e| e.to_string())
}

/// The start of s, enough to know it by, for the event log.
fn clip(s: &str) -> String {
    let n = s.chars().count();
    if n > 300 {
        format!("{}…", s.chars().take(300).collect::<String>())
    } else {
        s.to_string()
    }
}

/// v as the JSON answer, a line as Go's encoder writes it.
pub(crate) fn write_json<T: Serialize + ?Sized>(v: &T) -> Response {
    let mut b = serde_json::to_vec(v).unwrap_or_default();
    b.push(b'\n');
    let mut r = Response::new(200, b);
    r.set("Content-Type", "application/json");
    r.set("Cache-Control", "no-store");
    r
}

/// An error answer.
pub(crate) fn fail(code: u16, msg: &str) -> Response {
    let mut b = serde_json::to_vec(&json!({ "error": msg })).unwrap_or_default();
    b.push(b'\n');
    let mut r = Response::new(code, b);
    r.set("Content-Type", "application/json");
    r
}

/// A plain text answer, as Go's http.Error writes it.
fn text(code: u16, msg: &str) -> Response {
    let mut r = Response::new(code, msg.as_bytes().to_vec());
    r.set("Content-Type", "text/plain; charset=utf-8");
    r.set("X-Content-Type-Options", "nosniff");
    r
}
