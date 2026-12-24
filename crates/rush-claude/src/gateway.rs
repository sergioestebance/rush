//! What serve's login API (docs/remote.md, "Logins") asks of Claude Code's
//! logins, for a gateway that hands one machine's logins to others: a
//! login's sign-in from where it's freshest, kept only when newer,
//! renewed when the gateway asks (and only then, rush_state::renewal),
//! and a new one signed in with the manual-code flow `claude auth login`
//! offers, as Claude Code 2.1.323 has it.
//!
//! Where a login's sign-in is freshest is where renew_login refreshes it:
//! ~/.claude when it's signed in as the login, its home once it has one
//! (home.rs: the home is the source of truth once it took the sign-in),
//! else the vault.

use std::io;
use std::time::Duration;

use base64::Engine;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use rush_core::time::{Ms, now};
use rush_state::json::RawJson;
use rush_state::{Config, Login};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Digest;

use crate::account::Account;
use crate::files::{hex, mkdir_private, random_bytes};
use crate::home::{self, active, has_home, home_of};
use crate::json::nd;
use crate::login::{read_creds, signed_in_as, the_vault, usable, with_mcp_logins, write_creds};
use crate::oauth::{self, CLIENT_ID, OauthError};
use crate::usage::{Usage, load_fetched_usage, login_key, record_refusal};

/// Where Claude Code 2.1.323 sends you to sign in, with `code=true` for
/// the manual-code flow: the page shows a code to paste back.
pub const AUTHORIZE_URL: &str = "https://claude.com/cai/oauth/authorize";
/// Where that page sends the code, shown to you rather than to a server.
pub const REDIRECT_URI: &str = "https://platform.claude.com/oauth/code/callback";
/// The scopes Claude Code asks for.
pub const SCOPES: &str = "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";

/// Where a login's sign-in is freshest.
enum Place {
    /// A config folder holds it: ~/.claude or the login's home.
    Folder(Account),
    Vault,
}

fn place(cfg: &Config, id: &str) -> Place {
    let root = active(cfg);
    if signed_in_as(&root) == id && read_creds(&root).is_ok_and(|c| usable(&c)) {
        return Place::Folder(root);
    }
    let h = home_of(id);
    if has_home(&h) {
        return Place::Folder(h);
    }
    Place::Vault
}

fn read(p: &Place, id: &str) -> Option<Vec<u8>> {
    match p {
        Place::Folder(a) => read_creds(a).ok(),
        Place::Vault => the_vault().get(id).ok(),
    }
}

/// Login id's sign-in as stored, from where it's freshest.
pub fn credentials(cfg: &Config, id: &str) -> Option<Vec<u8>> {
    read(&place(cfg, id), id)
}

/// A sign-in's version: when its token expires (claudeAiOauth.expiresAt,
/// unix ms), 0 when it doesn't say. A refresh always moves it on.
pub fn version_of(cred: &[u8]) -> Ms {
    serde_json::from_slice::<Value>(cred)
        .ok()
        .and_then(|v| {
            let e = &v["claudeAiOauth"]["expiresAt"];
            e.as_i64().or_else(|| e.as_f64().map(|f| f as i64))
        })
        .unwrap_or(0)
}

/// Which sign-in cred is, without saying anything of it: hex of the first
/// 8 bytes of a SHA-256 of its refresh token, "" when it has none.
pub fn sign_in_of(cred: &[u8]) -> String {
    oauth::refresh_token(cred)
        .filter(|r| !r.is_empty())
        .map(|r| hex(&sha2::Sha256::digest(r.as_bytes())[..8]))
        .unwrap_or_default()
}

/// Whether cred can't sign anything in: no refresh token, or one
/// Anthropic has refused this run.
pub fn dead(cred: &[u8]) -> bool {
    !usable(cred) || oauth::refused(cred)
}

/// How long a gateway's write or renewal waits for a Claude Code
/// refreshing the same folder.
const LOCK_WAIT: Duration = Duration::from_secs(5);

/// Keeps cred as l's sign-in when it's newer than the one held, or none
/// is held, or the one held can't sign in, or new (a login rush didn't
/// keep): the vault's copy and, when a folder holds the login, the
/// folder's (its MCP servers' logins kept), under the vault's lock and
/// Claude Code's refresh lock. Whether it was kept, and the version held
/// after.
pub fn put(cfg: &Config, l: &Login, cred: &[u8], new: bool) -> Result<(bool, Ms), OauthError> {
    let v = the_vault();
    let _unlock = v.lock()?;
    let p = place(cfg, &l.id);
    if !new
        && let Some(held) = read(&p, &l.id)
        && !dead(&held)
        && version_of(cred) <= version_of(&held)
    {
        return Ok((false, version_of(&held)));
    }
    match &p {
        Place::Folder(a) => {
            let _release = oauth::refresh_lock(&a.config_dir, LOCK_WAIT)?;
            let live = match read_creds(a) {
                Ok(now) => with_mcp_logins(cred, &now),
                Err(_) => cred.to_vec(),
            };
            write_creds(a, &live)?;
            v.put(&l.id, &live)?;
        }
        Place::Vault => v.put(&l.id, cred)?,
    }
    Ok((true, version_of(cred)))
}

/// Refreshes login id's sign-in now, whatever rush's own checks would
/// say (a gateway asks, holding its lock across machines), under the
/// vault's lock and Claude Code's refresh lock on the folder holding it;
/// the folder and the vault both get the new one. Its version after.
pub fn renew_now(cfg: &Config, id: &str) -> Result<Ms, OauthError> {
    let v = the_vault();
    let mut sent = String::new();
    let res = (|| -> Result<Ms, OauthError> {
        let _unlock = v.lock()?;
        let p = place(cfg, id);
        // The sign-in sent, read under the vault's lock a put waits on: a
        // refusal is this one's, never one stored after.
        sent = read(&p, id).map(|c| sign_in_of(&c)).unwrap_or_default();
        match p {
            Place::Folder(a) => {
                let _release = oauth::refresh_lock(&a.config_dir, LOCK_WAIT)?;
                oauth::renew_at(&oauth::token_url(), &|| read_creds(&a), &|b| {
                    write_creds(&a, b).map_err(OauthError::from)
                })?;
                let now = read_creds(&a).map_err(|_| OauthError::NotSignedIn)?;
                v.put(id, &now)?;
                Ok(version_of(&now))
            }
            Place::Vault => {
                oauth::renew_at(
                    &oauth::token_url(),
                    &|| v.get(id).map_err(|_| OauthError::NotSignedIn),
                    &|b| v.put(id, b).map_err(OauthError::from),
                )?;
                Ok(version_of(&v.get(id)?))
            }
        }
    })();
    if res == Err(OauthError::Revoked) {
        // Kept past this run, which alone knows it otherwise (oauth.rs).
        let path = rush_state::dir().join("usage.json");
        let _ = record_refusal(&path, &login_key(id), &sent, &OauthError::Revoked);
    }
    let mut f = json!({"account": login_key(id), "why": "the gateway asked"});
    if let Err(e) = &res {
        f["err"] = json!(e.to_string());
    }
    rush_sys::events::log("signin-renewed", f);
    res
}

/// The login new Claude Code sessions run on here: the one in use in its
/// home, else the one ~/.claude is signed in as.
pub fn in_use(cfg: &Config) -> String {
    let id = home::using();
    if !id.is_empty() && cfg.login(&id).is_some() {
        return id;
    }
    signed_in_as(&active(cfg))
}

/// Makes l the login new sessions run on, as the accounts screen's
/// switch does: running sessions follow once their cache has cooled.
pub fn use_login(cfg: &Config, l: &Login) -> io::Result<()> {
    home::use_login(&active(cfg), l)?;
    // Readied for sessions to start on, as a switch does; never renewed
    // where a gateway hands out the logins.
    let _ = oauth::renew_if_stale(&home::run_account(cfg));
    Ok(())
}

/// Drops login id's vault sign-in and its home. New sessions that ran on
/// it move to another login first: one not borrowed when there is one.
pub fn forget(cfg: &Config, id: &str) -> io::Result<()> {
    if in_use(cfg) == id {
        let mut others: Vec<&Login> = cfg.logins.iter().filter(|l| l.id != id).collect();
        others.sort_by_key(|l| l.borrowed);
        for l in others {
            if use_login(cfg, l).is_ok() {
                break;
            }
        }
    }
    match home::forget_login(id) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()), // gone already
    }
}

/// The reading usage.json keeps for login id: the fuller of its 5-hour
/// and weekly windows, as a whole percent, and when that one resets.
pub fn usage(id: &str) -> Option<(i64, Ms)> {
    let all = load_fetched_usage(&rush_state::dir().join("usage.json"));
    let u = all.get(&login_key(id))?.usage.clone().since(now());
    [u.five_hour, u.seven_day]
        .into_iter()
        .filter(|w| w.present)
        .max_by(|a, b| a.percent.total_cmp(&b.percent))
        .map(|w| (w.percent.round().clamp(0.0, 100.0) as i64, w.resets_at))
}

/// Whether login id is signed out: no sign-in it can use, or the one it
/// holds is the very one Anthropic refused last (usage.json's
/// refusedSignIn). A refusal of an older sign-in says nothing about one
/// stored since, however it got here: a gateway's put, a renewal, a
/// sign-in, the folder's own refresh.
pub fn signed_out(cfg: &Config, id: &str) -> bool {
    let all = load_fetched_usage(&rush_state::dir().join("usage.json"));
    signed_out_given(
        credentials(cfg, id).as_deref(),
        all.get(&login_key(id)).map(|f| &f.usage),
    )
}

fn signed_out_given(cred: Option<&[u8]>, kept: Option<&Usage>) -> bool {
    let Some(cred) = cred else {
        return true;
    };
    if dead(cred) {
        return true;
    }
    let held = sign_in_of(cred);
    kept.is_some_and(|u| !held.is_empty() && u.refused_sign_in == held)
}

/// A login's plan as shown: what its sign-in says (subscriptionType),
/// else its profile's organization type, capitalised; "" when unknown.
pub fn plan(l: &Login, cred: Option<&[u8]>) -> String {
    let from_cred = cred
        .and_then(|c| serde_json::from_slice::<Value>(c).ok())
        .and_then(|v| {
            v["claudeAiOauth"]["subscriptionType"]
                .as_str()
                .map(str::to_string)
        })
        .unwrap_or_default();
    let p = if from_cred.trim().is_empty() {
        l.profile
            .as_ref()
            .and_then(|p| serde_json::from_str::<Value>(p.get()).ok())
            .and_then(|v| v["organizationType"].as_str().map(str::to_string))
            .unwrap_or_default()
    } else {
        from_cred
    };
    let p = p.trim().to_lowercase();
    let p = p.strip_prefix("claude_").unwrap_or(&p);
    let mut c = p.chars();
    match c.next() {
        Some(f) => f.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

// ---- Signing in a new login (claude auth login's manual-code flow) ----

/// One sign-in under way: what proves the code is this one's (PKCE's
/// verifier) and the state the code comes back with.
#[derive(Clone, Debug)]
pub struct Pkce {
    pub verifier: String,
    pub state: String,
}

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

/// What a form value keeps as it is: letters, digits and -._~.
const FORM: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// s as a form value, as Claude Code's URLSearchParams has it: space as +,
/// all but FORM's own as %XX. "%" is escaped too, so each "%20" is a space.
fn form(s: &str) -> String {
    utf8_percent_encode(s, FORM).to_string().replace("%20", "+")
}

impl Pkce {
    /// A new sign-in: 32 random bytes each for its verifier and state.
    pub fn new() -> Pkce {
        Pkce {
            verifier: b64(&random_bytes::<32>()),
            state: b64(&random_bytes::<32>()),
        }
    }

    /// The page to sign in on, as Claude Code opens it.
    pub fn url(&self) -> String {
        let challenge = b64(&sha2::Sha256::digest(self.verifier.as_bytes()));
        format!(
            "{AUTHORIZE_URL}?code=true&client_id={CLIENT_ID}&response_type=code&redirect_uri={}&scope={}&code_challenge={challenge}&code_challenge_method=S256&state={}",
            form(REDIRECT_URI),
            form(SCOPES),
            form(&self.state)
        )
    }
}

impl Default for Pkce {
    fn default() -> Self {
        Pkce::new()
    }
}

/// Why a sign-in couldn't be finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinishError {
    /// What was pasted, or the token endpoint, refused it: a short reason,
    /// never a token.
    Refused(String),
    /// Anything else: the network, a folder.
    Failed(String),
}

impl std::fmt::Display for FinishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FinishError::Refused(s) | FinishError::Failed(s) => f.write_str(s),
        }
    }
}

/// An error answer's code, short: a string, or an object's type.
fn error_code(v: &Value) -> String {
    let e = serde_json::value::to_raw_value(&v["error"]).ok();
    oauth::oauth_error(e.as_deref())
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(60)
        .collect()
}

/// Finishes p's sign-in with what the page showed ("code#state", or the
/// code alone): the code exchanged for a sign-in at the token endpoint,
/// who it is read from Anthropic's profile, then kept as the accounts
/// screen's sign-in keeps one (a folder of its own, then the vault, and
/// the login's home when it has one). The login it is.
pub fn finish(p: &Pkce, pasted: &str) -> Result<Login, FinishError> {
    let pasted = pasted.trim();
    let (code, state) = match pasted.split_once('#') {
        Some((c, s)) => (c.trim(), Some(s.trim())),
        None => (pasted, None),
    };
    if code.is_empty() {
        return Err(FinishError::Refused("no code".into()));
    }
    if state.is_some_and(|s| s != p.state) {
        return Err(FinishError::Refused(
            "the code is another sign-in's (state doesn't match)".into(),
        ));
    }
    let ask = json!({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": REDIRECT_URI,
        "client_id": CLIENT_ID,
        "code_verifier": p.verifier,
        "state": p.state,
    });
    let mut res = oauth::agent(Duration::from_secs(30))
        .post(&oauth::token_url())
        .header("Content-Type", "application/json")
        .send(ask.to_string().as_bytes())
        .map_err(|_| FinishError::Failed("token request failed".into()))?;
    let status = res.status().as_u16();
    let got: Value = serde_json::from_slice(&oauth::body(&mut res)).unwrap_or(Value::Null);
    if status != 200 {
        let code = error_code(&got);
        return Err(FinishError::Refused(if code.is_empty() {
            format!("the token endpoint returned {status}")
        } else {
            format!("the token endpoint refused the code: {code}")
        }));
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Got {
        #[serde(deserialize_with = "nd")]
        access_token: String,
        #[serde(deserialize_with = "nd")]
        refresh_token: String,
        #[serde(deserialize_with = "nd")]
        expires_in: i64,
        #[serde(deserialize_with = "nd")]
        scope: String,
    }
    let g: Got = serde_json::from_value(got).unwrap_or_default();
    if g.access_token.is_empty() || g.refresh_token.is_empty() {
        return Err(FinishError::Refused(
            "the token endpoint answered without a sign-in".into(),
        ));
    }
    let prof = profile(&g.access_token)?;
    let org = &prof["organization"];
    let sub = org["organization_type"]
        .as_str()
        .unwrap_or_default()
        .trim_start_matches("claude_")
        .to_string();
    let mut oauth_creds = json!({
        "accessToken": g.access_token,
        "refreshToken": g.refresh_token,
        "expiresAt": now().saturating_add(g.expires_in.max(0).saturating_mul(1000)),
        "scopes": g.scope.split_whitespace().collect::<Vec<_>>(),
    });
    if !sub.is_empty() {
        oauth_creds["subscriptionType"] = json!(sub);
    }
    let cred = json!({"claudeAiOauth": oauth_creds});
    let acct = &prof["account"];
    let mut who = serde_json::Map::new();
    for (k, v) in [
        ("accountUuid", &acct["uuid"]),
        ("emailAddress", &acct["email"]),
        ("organizationUuid", &org["uuid"]),
        ("organizationName", &org["name"]),
        ("displayName", &acct["display_name"]),
        ("billingType", &org["billing_type"]),
        ("hasExtraUsageEnabled", &org["has_extra_usage_enabled"]),
        ("organizationType", &org["organization_type"]),
        ("organizationRateLimitTier", &org["rate_limit_tier"]),
    ] {
        if !v.is_null() {
            who.insert(k.into(), v.clone());
        }
    }
    if acct["uuid"].as_str().unwrap_or_default().is_empty() {
        return Err(FinishError::Failed(
            "Anthropic's profile names no account".into(),
        ));
    }
    adopt(&cred, &Value::Object(who)).map_err(|e| FinishError::Failed(e.to_string()))
}

/// Who a new sign-in's token is: Anthropic's profile.
fn profile(token: &str) -> Result<Value, FinishError> {
    let b = oauth::profile_at(&oauth::api(), token).map_err(|e| {
        FinishError::Failed(match e {
            OauthError::Expired => "profile request returned 401".into(),
            e => e.to_string(),
        })
    })?;
    serde_json::from_slice(&b)
        .map_err(|_| FinishError::Failed("Anthropic's profile isn't readable".into()))
}

/// Keeps a sign-in made here as its login's, the way the accounts screen
/// keeps one `claude auth login` made: written into a folder of its own,
/// then taken from there (home::adopt_login).
fn adopt(cred: &Value, who: &Value) -> io::Result<Login> {
    let scratch = Account::at(
        "sign-in",
        rush_state::dir().join(format!("signin-{}", hex(&random_bytes::<4>()))),
    );
    mkdir_private(&scratch.config_dir)?;
    let res = (|| {
        let prof = RawJson::from_value(who).map_err(io::Error::other)?;
        crate::login::write_profile(&scratch.state_path(), &prof)?;
        write_creds(
            &scratch,
            &serde_json::to_vec(cred).map_err(io::Error::other)?,
        )?;
        home::adopt_login(&scratch)
    })();
    if res.is_err() {
        let _ = crate::login::delete_creds(&scratch);
        let _ = std::fs::remove_dir_all(&scratch.config_dir);
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sign_in_page() {
        let p = Pkce {
            verifier: "v".into(),
            state: "s-1".into(),
        };
        let challenge = b64(&sha2::Sha256::digest(b"v"));
        assert_eq!(
            p.url(),
            format!(
                "https://claude.com/cai/oauth/authorize?code=true&client_id=9d1c250a-e61b-44d9-88ed-5944d1962f5e&response_type=code&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&scope=org%3Acreate_api_key+user%3Aprofile+user%3Ainference+user%3Asessions%3Aclaude_code+user%3Amcp_servers+user%3Afile_upload&code_challenge={challenge}&code_challenge_method=S256&state=s-1"
            )
        );
        let a = Pkce::new();
        let b = Pkce::new();
        assert_ne!(a.verifier, b.verifier);
        assert_eq!(a.verifier.len(), 43, "32 bytes, base64url");
    }

    #[test]
    fn versions_and_plans() {
        assert_eq!(version_of(br#"{"claudeAiOauth":{"expiresAt":42}}"#), 42);
        assert_eq!(version_of(b"{}"), 0);
        let l = Login::default();
        assert_eq!(
            plan(&l, Some(br#"{"claudeAiOauth":{"subscriptionType":"max"}}"#)),
            "Max"
        );
        let l = Login {
            profile: Some(RawJson::from_value(&json!({"organizationType": "claude_pro"})).unwrap()),
            ..Login::default()
        };
        assert_eq!(plan(&l, None), "Pro");
        assert_eq!(plan(&Login::default(), None), "");
    }

    /// A sign-in with refresh token r, for the signed-out tests.
    fn cred(r: &str) -> Vec<u8> {
        format!(
            r#"{{"claudeAiOauth":{{"accessToken":"t-{r}","refreshToken":"{r}","expiresAt":42}}}}"#
        )
        .into_bytes()
    }

    /// A usage.json entry's reading, from its JSON.
    fn kept(j: Value) -> Usage {
        serde_json::from_value(j).unwrap()
    }

    // A reading that failed on an older sign-in says nothing about the one
    // signed in since: it's the newer one that's asked about.
    #[test]
    fn a_stale_refusal_is_not_the_new_sign_in() {
        let (old, new) = (cred("old-r"), cred("new-r"));
        let u = kept(json!({
            "Problem": "sign-in revoked · l signs in again",
            "refusedSignIn": sign_in_of(&old),
        }));
        assert!(signed_out_given(Some(&old), Some(&u)), "the refused one");
        assert!(
            !signed_out_given(Some(&new), Some(&u)),
            "signed in again since, yet still signed out"
        );
    }

    // usage.json entries written before the refusal was kept say which
    // sign-in in words only, and none has one: they say nothing.
    #[test]
    fn an_entry_without_the_refused_sign_in_says_nothing() {
        let u = kept(json!({
            "Problem": "rush's sign-in for it is another account's; sign in again",
            "FetchedAt": "2026-12-16T10:00:00Z",
        }));
        assert!(!signed_out_given(Some(&cred("new-r")), Some(&u)));
        assert!(!signed_out_given(Some(&cred("new-r")), None));
        assert!(signed_out_given(None, Some(&u)), "no sign-in at all");
    }

    // A sign-in refused as another account's stays signed out when the
    // next ask with it fails on its request: that says nothing of the
    // sign-in.
    #[test]
    fn a_failed_ask_keeps_the_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("usage.json");
        let c = cred("other-r");
        let fp = || sign_in_of(&c);
        crate::usage::refresh_usage_for(&path, "k", false, fp, || Err(OauthError::OtherAccount));
        crate::usage::refresh_usage_for(&path, "k", false, fp, || {
            Err(OauthError::Other("usage request failed".into()))
        });
        let all = load_fetched_usage(&path);
        assert!(signed_out_given(Some(&c), all.get("k").map(|f| &f.usage)));
    }

    // A sign-in refused now still reads signed out.
    #[test]
    fn a_sign_in_refused_now_reads_signed_out() {
        let c = cred("now-r");
        let u = kept(json!({
            "Problem": "rush's sign-in for it is another account's; sign in again",
            "refusedSignIn": sign_in_of(&c),
        }));
        assert!(signed_out_given(Some(&c), Some(&u)));
        assert!(signed_out_given(Some(b"{}"), None), "no refresh token");
    }
}
