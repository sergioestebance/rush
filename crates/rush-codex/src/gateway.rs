//! What serve's login API (docs/remote.md, "Logins") asks of Codex's
//! accounts, for a gateway that hands one machine's logins to others: an
//! account's auth.json from where it's freshest (CODEX_HOME's own while
//! it's the one in use, else the vault's), kept only when newer, renewed
//! when the gateway asks (and only then, rush_state::renewal), switched
//! to, dropped, and a new one signed in with `codex login --device-auth`.

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use rush_core::adapter::{Account, Kind, Profile};
use rush_core::time::{Ms, now, parse_rfc3339};
use rush_state::{Config, SignIn};
use serde_json::Value;

use crate::KIND;
use crate::accounts::{adopt_home, scratch_home, vault_key, who_is, write_atomic};
use crate::fresh::{refreshed, refused, token_url};
use crate::json::{get, s};

/// Codex's home here: CODEX_HOME, else ~/.codex.
pub fn home() -> PathBuf {
    PathBuf::from(crate::conn::codex_home(""))
}

fn profile() -> Profile {
    Profile {
        kind: Kind::from(KIND),
        name: String::new(),
        dir: home().to_string_lossy().into_owned(),
    }
}

/// The codex program, found as rush finds it (on PATH, else where the
/// registry found it); None when it isn't installed.
pub fn program() -> Option<String> {
    let p = crate::rpc::program();
    if p != KIND {
        return Some(p); // the registry's
    }
    crate::rpc::on_path(KIND).then_some(p)
}

/// The account Codex's home is signed in as now: the one new sessions
/// run on.
pub fn live_id() -> Option<String> {
    let b = std::fs::read(home().join("auth.json")).ok()?;
    who_is(&b).ok().map(|a| a.id)
}

/// Who an auth.json signs in as: id, email and plan, never a secret.
pub fn who(auth: &[u8]) -> Result<Account, String> {
    who_is(auth).map_err(|e| e.to_string())
}

/// An auth.json's version: when it was last refreshed (last_refresh, as
/// unix ms), 0 when it doesn't say.
pub fn version_of(auth: &[u8]) -> Ms {
    serde_json::from_slice::<Value>(auth)
        .map(|v| parse_rfc3339(s(&v, "last_refresh")))
        .unwrap_or(0)
}

fn refresh_of(auth: &[u8]) -> String {
    serde_json::from_slice::<Value>(auth)
        .ok()
        .and_then(|v| get(&v, "tokens").map(|t| s(t, "refresh_token").to_string()))
        .unwrap_or_default()
}

fn api_key_of(auth: &[u8]) -> bool {
    serde_json::from_slice::<Value>(auth).is_ok_and(|v| !s(&v, "OPENAI_API_KEY").is_empty())
}

/// Whether an auth.json can sign in: a ChatGPT sign-in with a refresh
/// token, or an API key.
pub fn usable(auth: &[u8]) -> bool {
    !refresh_of(auth).is_empty() || api_key_of(auth)
}

/// Whether an auth.json can't sign in: not usable, or its refresh token
/// refused this run.
pub fn dead(auth: &[u8]) -> bool {
    let r = refresh_of(auth);
    !usable(auth) || (!r.is_empty() && refused(&r))
}

/// Account id's auth.json from where it's freshest: Codex's home while
/// it's signed in as id, else the vault's.
pub fn credentials(id: &str) -> Option<Vec<u8>> {
    if live_id().as_deref() == Some(id)
        && let Ok(b) = std::fs::read(home().join("auth.json"))
    {
        return Some(b);
    }
    rush_state::vault::vault().get(&vault_key(id)).ok()
}

/// Keeps auth as account id's when it's newer than the one held, or none
/// is held, or the one held can't sign in, or new (an account rush didn't
/// keep): the vault's copy, and Codex's home's when it's the account in
/// use, under the vault's lock. Whether it was kept, and the version held
/// after.
pub fn put(id: &str, auth: &[u8], new: bool) -> std::io::Result<(bool, Ms)> {
    let v = rush_state::vault::vault();
    let _lock = v.lock()?;
    if !new
        && let Some(held) = credentials(id)
        && !dead(&held)
        && version_of(auth) <= version_of(&held)
    {
        return Ok((false, version_of(&held)));
    }
    v.put(&vault_key(id), auth)?;
    if live_id().as_deref() == Some(id) {
        write_atomic(&home().join("auth.json"), auth)?;
    }
    Ok((true, version_of(auth)))
}

/// Why a renewal didn't happen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewError {
    /// OpenAI refused its refresh token: sign in again.
    Revoked,
    /// rush holds no sign-in for it.
    NotSignedIn,
    Failed(String),
}

impl std::fmt::Display for RenewError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RenewError::Revoked => f.write_str("revoked"),
            RenewError::NotSignedIn => f.write_str("not signed in"),
            RenewError::Failed(e) => f.write_str(e),
        }
    }
}

/// Refreshes account id's sign-in now, as Codex would (fresh.rs), under
/// the vault's lock: the vault and, while it's the one in use, Codex's
/// home get the new one. An API key has nothing to refresh. Its version
/// after.
pub fn renew_now(id: &str) -> Result<Ms, RenewError> {
    let v = rush_state::vault::vault();
    let res = (|| {
        let _lock = v.lock().map_err(|e| RenewError::Failed(e.to_string()))?;
        let cur = credentials(id).ok_or(RenewError::NotSignedIn)?;
        let refresh = refresh_of(&cur);
        if refresh.is_empty() {
            return if api_key_of(&cur) {
                Ok(version_of(&cur))
            } else {
                Err(RenewError::NotSignedIn)
            };
        }
        let next = refreshed(&token_url(), &cur, &refresh, id).map_err(|e| {
            if refused(&refresh) {
                RenewError::Revoked
            } else {
                RenewError::Failed(e.to_string())
            }
        })?;
        v.put(&vault_key(id), &next)
            .map_err(|e| RenewError::Failed(e.to_string()))?;
        if live_id().as_deref() == Some(id) {
            write_atomic(&home().join("auth.json"), &next)
                .map_err(|e| RenewError::Failed(e.to_string()))?;
        }
        Ok(version_of(&next))
    })();
    let mut f = rush_events::Fields::new();
    f.insert("account".into(), format!("codex:{id}").into());
    f.insert("why".into(), "the gateway asked".into());
    if let Err(e) = &res {
        f.insert("err".into(), e.to_string().into());
    }
    rush_events::log("signin-renewed", f);
    res
}

fn account_of(s: &SignIn) -> Account {
    Account {
        kind: Kind::from(KIND),
        id: s.id.clone(),
        key: format!("codex:{}", s.id),
        name: s.name.clone(),
        email: s.email.clone(),
        plan: s.plan.clone(),
        ..Account::default()
    }
}

/// Makes s the account new Codex sessions run on: its auth.json in
/// Codex's home, the one there kept first, as the accounts screen's
/// switch does.
pub fn use_login(s: &SignIn) -> Result<(), String> {
    let dir = home();
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    crate::accounts::switch(&profile(), &account_of(s)).map_err(|e| e.to_string())
}

/// Drops rush's copy of account id's sign-in. While Codex's home is
/// signed in as it, new sessions move to another account cfg keeps
/// first, when one can be switched to.
pub fn forget(cfg: &Config, id: &str) -> Result<(), String> {
    if live_id().as_deref() == Some(id) {
        for s in cfg.sign_ins_of(KIND).iter().filter(|s| s.id != id) {
            if use_login(s).is_ok() {
                break;
            }
        }
    }
    match rush_state::vault::vault().forget(&vault_key(id)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
        _ => Ok(()),
    }
}

/// The limits quotas.json keeps for account id: the fullest window that
/// limits every model, as a whole percent, and when it resets.
pub fn usage(id: &str) -> Option<(i64, Ms)> {
    let all = rush_core::usage::load(&rush_state::dir().join("quotas.json"));
    let q = all.get(&format!("codex:{id}"))?.since(now());
    q.windows
        .iter()
        .filter(|w| w.scope.models.is_empty())
        .max_by(|a, b| a.percent.total_cmp(&b.percent))
        .map(|w| (w.percent.round().clamp(0.0, 100.0) as i64, w.resets_at))
}

/// Whether account id is signed out: no sign-in that can be used, or one
/// OpenAI refused (dead). quotas.json isn't asked: a failed reading of the
/// account's own is kept under its Codex home's key, never under
/// codex:<id>, and one taken with an older sign-in says nothing about the
/// one held now.
pub fn signed_out(id: &str) -> bool {
    signed_out_given(credentials(id).as_deref())
}

fn signed_out_given(auth: Option<&[u8]>) -> bool {
    auth.is_none_or(dead)
}

/// Whether a gateway hands out this machine's logins and the Codex home
/// (CODEX_HOME's when "") is signed in to a ChatGPT account rush keeps: a
/// key in the environment would run its sessions on someone else.
pub(crate) fn on_stored_login(dir: &str) -> bool {
    if !rush_state::renewal::by_gateway() {
        return false;
    }
    let dir = if dir.is_empty() {
        home()
    } else {
        PathBuf::from(dir)
    };
    let Ok(b) = std::fs::read(dir.join("auth.json")) else {
        return false;
    };
    let chatgpt = serde_json::from_slice::<Value>(&b)
        .ok()
        .and_then(|v| get(&v, "tokens").map(|t| s(t, "account_id").to_string()))
        .filter(|id| !id.is_empty());
    let Some(id) = chatgpt else {
        return false;
    };
    rush_state::Store::load()
        .config
        .sign_ins_of(KIND)
        .iter()
        .any(|s| s.id == id)
}

/// The variables that sign Codex in with a key in place of its home's
/// sign-in: dropped on a stored login (on_stored_login).
pub(crate) const KEYS: &[&str] = &["OPENAI_API_KEY", "CODEX_API_KEY"];

// ---- Signing in a new account (codex login --device-auth) ----

/// `codex login --device-auth` under way in a scratch home: the page to
/// open and the code to enter there.
pub struct DeviceLogin {
    pub child: Child,
    pub home: PathBuf,
    pub url: String,
    pub code: String,
}

/// s without its terminal colours.
fn plain(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\u{1b}' {
            if it.peek() == Some(&'[') {
                it.next();
                for c in it.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

/// The page and the code in what device-auth printed so far, once both
/// are there: the first https URL, then the first word after it shaped
/// like a code (letters or digits in groups joined by dashes).
pub fn parse_device(out: &str) -> Option<(String, String)> {
    let text = plain(out);
    let mut url = None;
    for w in text.split_whitespace() {
        if url.is_none() {
            if let Some(i) = w.find("https://") {
                url = Some(
                    w[i..]
                        .trim_end_matches(|c: char| !(c.is_ascii_alphanumeric() || c == '/'))
                        .to_string(),
                );
            }
            continue;
        }
        let parts: Vec<&str> = w.split('-').collect();
        if parts.len() >= 2
            && parts.iter().all(|p| {
                p.len() >= 3
                    && p.chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            })
        {
            return Some((url?, w.to_string()));
        }
    }
    None
}

/// Starts `codex login --device-auth` in a scratch home that keeps its
/// sign-in in a file, and waits up to wait for it to print the page and
/// code. Its output goes on being read, so it never blocks on it.
pub fn device_login(wait: Duration) -> Result<DeviceLogin, String> {
    let Some(prog) = program() else {
        return Err("codex is not installed on this machine".into());
    };
    let home = scratch_home().map_err(|e| e.to_string())?;
    let mut child = Command::new(prog)
        .args([
            "login",
            "--device-auth",
            "-c",
            "cli_auth_credentials_store=\"file\"",
        ])
        .env("CODEX_HOME", &home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            let _ = std::fs::remove_dir_all(&home);
            format!("couldn't start codex login: {e}")
        })?;
    let (tx, rx) = mpsc::channel::<String>();
    let pipes: Vec<Box<dyn Read + Send>> = [
        child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
        child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    ]
    .into_iter()
    .flatten()
    .collect();
    for p in pipes {
        let tx = tx.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(p).lines() {
                let Ok(line) = line else { return };
                let _ = tx.send(line);
            }
        });
    }
    drop(tx);
    let end = Instant::now() + wait;
    let mut out = String::new();
    loop {
        if let Some((url, code)) = parse_device(&out) {
            return Ok(DeviceLogin {
                child,
                home,
                url,
                code,
            });
        }
        let left = end.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left.min(Duration::from_millis(200))) {
            Ok(l) => {
                out.push_str(&l);
                out.push('\n');
            }
            Err(mpsc::RecvTimeoutError::Timeout) if !left.is_zero() => {}
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = std::fs::remove_dir_all(&home);
                return Err("codex login printed no page and code to sign in with".into());
            }
        }
    }
}

/// Takes the sign-in device-auth made in home into the vault, then
/// removes home: the account it signs in as.
pub fn adopt(home: &Path) -> Result<Account, String> {
    adopt_home(home).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_auth_output() {
        let out = "Welcome to Codex\n\u{1b}[1mFollow these steps\u{1b}[0m\n1. Open this link in your browser\n   \u{1b}[94mhttps://auth.openai.com/codex/device\u{1b}[0m\n\n2. Enter this one-time code (expires in 15 minutes)\n   \u{1b}[94mABCD-1234\u{1b}[0m\n";
        assert_eq!(
            parse_device(out),
            Some((
                "https://auth.openai.com/codex/device".into(),
                "ABCD-1234".into()
            ))
        );
        assert_eq!(parse_device("https://x.example/device\nwaiting"), None);
        assert_eq!(parse_device("CODE-1234 before any link"), None);
    }

    #[test]
    fn versions_and_use() {
        assert_eq!(
            version_of(br#"{"last_refresh":"2026-01-01T00:00:00Z"}"#),
            parse_rfc3339("2026-01-01T00:00:00Z")
        );
        assert_eq!(version_of(b"{}"), 0);
        assert!(usable(br#"{"tokens":{"refresh_token":"r"}}"#));
        assert!(usable(br#"{"OPENAI_API_KEY":"sk-fake"}"#));
        assert!(!usable(br#"{"tokens":{}}"#));
    }

    // A quotas.json entry's problem, whichever sign-in it was read with,
    // says nothing about the sign-in held now: a usable one reads signed
    // in, one that can't sign in reads signed out.
    #[test]
    fn a_stale_problem_is_not_the_new_sign_in() {
        assert!(!signed_out_given(Some(
            br#"{"tokens":{"refresh_token":"new-r"}}"#
        )));
        assert!(signed_out_given(Some(br#"{"tokens":{}}"#)));
        assert!(signed_out_given(None));
    }
}
