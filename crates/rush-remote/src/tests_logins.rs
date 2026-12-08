//! The login API (logins.rs) and serve's switching (switcher.rs), through
//! serve's handler, in the test sandbox's home: its vault is the
//! sandbox's keychain (a map in this process) or files, and Anthropic and
//! OpenAI are fake servers on loopback. Every token here is fake.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine;
use rush_core::time::now;
use rush_state::{Config, Login, SignIn, Store};
use serde_json::{Value, json};
use sha2::Digest;

use crate::config::Config as RemoteConfig;
use crate::http::{Request, Response};
use crate::server::Server;
use crate::switcher::Switcher;

const TOKEN: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// Nothing listens here: an unpointed request fails at once.
const NOWHERE: &str = "http://127.0.0.1:9/";

/// What a fake server was asked: each request's first line and body.
type Asked = Arc<Mutex<Vec<(String, String)>>>;

/// A server answering each request by the first route whose path prefix
/// matches it (404 when none does), until the test ends. Its URL, and
/// what it was asked.
fn fake(routes: Vec<(&'static str, u16, String)>) -> (String, Asked) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", l.local_addr().unwrap());
    let asked: Asked = Arc::default();
    let a = asked.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut first = String::new();
            let _ = r.read_line(&mut first);
            let mut len = 0;
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut b = vec![0; len];
            let _ = r.read_exact(&mut b);
            let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
            a.lock()
                .unwrap()
                .push((first.trim().to_string(), String::from_utf8_lossy(&b).into()));
            let (status, body) = routes
                .iter()
                .find(|(p, _, _)| path.starts_with(p))
                .map(|(_, st, b)| (*st, b.clone()))
                .unwrap_or((404, "{}".into()));
            let _ = write!(
                s,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, asked)
}

/// The sandbox's home for one test, with config.json's logins, the
/// readings and the login in use as a fresh home has them, and Anthropic
/// and OpenAI pointed nowhere.
fn setup() -> MutexGuard<'static, ()> {
    let g = crate::testutil::home();
    rush_claude::oauth::point_at(NOWHERE, NOWHERE);
    rush_codex::point_at(NOWHERE);
    let d = rush_state::dir();
    for f in [
        "config.json",
        "config.json.bak",
        "usage.json",
        "quotas.json",
    ] {
        let _ = std::fs::remove_file(d.join(f));
    }
    let _ = rush_claude::home::set_using("");
    let _ = std::fs::remove_file(rush_codex::gateway::home().join("auth.json"));
    g
}

fn server() -> Arc<Server> {
    let mut s = Server::new(
        RemoteConfig {
            name: "box".into(),
            ..RemoteConfig::default()
        },
        TOKEN.into(),
        rush_core::adapter::Registry::new(),
    );
    s.bad_guess = Duration::ZERO;
    Arc::new(s)
}

fn call(s: &Arc<Server>, method: &str, path: &str, body: &str) -> Response {
    let r = Request::new(method, path)
        .with_body(body)
        .with_header("Host", "rush.test")
        .with_header("Authorization", &format!("Bearer {TOKEN}"))
        .with_header("Content-Type", "application/json");
    s.handler()(&r)
}

fn body(r: &Response) -> Value {
    serde_json::from_slice(r.bytes()).unwrap_or(Value::Null)
}

fn save(f: impl FnOnce(&mut Config)) {
    let mut st = Store::load();
    f(&mut st.config);
    st.save_config().unwrap();
}

fn claude_login(id: &str, email: &str) -> Login {
    Login {
        id: id.into(),
        name: email.split('@').next().unwrap_or("").into(),
        email: email.into(),
        profile: Some(
            rush_state::json::RawJson::from_value(
                &json!({"accountUuid": id, "emailAddress": email}),
            )
            .unwrap(),
        ),
        ..Login::default()
    }
}

fn claude_cred(refresh: &str, expires: i64) -> Value {
    json!({"claudeAiOauth": {"accessToken": format!("fake-access-{refresh}"), "refreshToken": refresh, "expiresAt": expires, "scopes": ["user:inference"], "subscriptionType": "max"}})
}

/// A Claude login kept in config.json and the vault.
fn keep_claude(id: &str, cred: &Value) {
    save(|c| {
        c.logins
            .push(claude_login(id, &format!("{id}@acme.example")))
    });
    rush_state::vault()
        .put(id, &serde_json::to_vec(cred).unwrap())
        .unwrap();
}

fn id_token(email: &str) -> String {
    let claims =
        json!({"email": email, "https://api.openai.com/auth": {"chatgpt_plan_type": "plus"}});
    format!(
        "e30.{}.sig",
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&claims).unwrap())
    )
}

fn codex_auth(id: &str, refresh: &str, last: &str) -> Value {
    json!({"OPENAI_API_KEY": null, "tokens": {"id_token": id_token(&format!("{id}@acme.example")), "access_token": "fake-codex-access", "refresh_token": refresh, "account_id": id}, "last_refresh": last})
}

/// A Codex account kept in config.json and the vault.
fn keep_codex(id: &str, auth: &Value) {
    save(|c| {
        c.sign_ins.push(SignIn {
            kind: "codex".into(),
            id: id.into(),
            name: id.into(),
            email: format!("{id}@acme.example"),
            plan: "plus".into(),
        })
    });
    rush_state::vault()
        .put(&format!("codex:{id}"), &serde_json::to_vec(auth).unwrap())
        .unwrap();
}

fn listed<'a>(v: &'a Value, id: &str) -> &'a Value {
    v["logins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["id"] == id)
        .unwrap_or_else(|| panic!("{id} isn't listed: {v}"))
}

#[test]
fn lists_logins_and_hands_out_their_sign_ins() {
    let _h = setup();
    let s = server();
    keep_claude(
        "u-list-1",
        &claude_cred("fake-refresh-list", 1_900_000_000_000),
    );
    keep_codex(
        "acct-list-1",
        &codex_auth("acct-list-1", "fake-codex-r", "2026-01-01T00:00:00Z"),
    );
    rush_claude::usage::record_usage(
        &rush_state::dir().join("usage.json"),
        "login:u-list-1",
        rush_claude::usage::Usage {
            five_hour: rush_claude::usage::Window {
                present: true,
                percent: 30.0,
                resets_at: now() + 3_600_000,
            },
            seven_day: rush_claude::usage::Window {
                present: true,
                percent: 61.4,
                resets_at: now() + 86_400_000,
            },
            fetched_at: now(),
            ..Default::default()
        },
    )
    .unwrap();

    let r = call(&s, "GET", "/api/logins", "");
    assert_eq!(r.status, 200);
    let v = body(&r);
    assert_eq!(v["canAdd"], json!({"claude": true, "codex": false}));
    let c = listed(&v, "u-list-1");
    let mut keys: Vec<&String> = c.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "address",
            "id",
            "inUse",
            "plan",
            "provider",
            "signedOut",
            "usage",
            "version"
        ]
    );
    assert_eq!(c["provider"], "claude");
    assert_eq!(c["address"], "u-list-1@acme.example");
    assert_eq!(c["plan"], "Max");
    assert_eq!(c["inUse"], false);
    assert_eq!(c["signedOut"], false);
    assert_eq!(c["version"], 1_900_000_000_000i64);
    assert_eq!(c["usage"]["usedPercent"], 61);
    assert!(c["usage"]["resetsAt"].as_i64().unwrap() > now() + 3_600_000);
    let x = listed(&v, "acct-list-1");
    assert_eq!(x["provider"], "codex");
    assert_eq!(x["plan"], "Plus");
    assert_eq!(x["usage"], Value::Null);
    assert_eq!(
        x["version"],
        rush_core::time::parse_rfc3339("2026-01-01T00:00:00Z")
    );

    let r = call(&s, "GET", "/api/logins/claude/u-list-1/credentials", "");
    assert_eq!(r.status, 200);
    let v = body(&r);
    assert_eq!(v["version"], 1_900_000_000_000i64);
    assert_eq!(
        v["credentials"],
        claude_cred("fake-refresh-list", 1_900_000_000_000)
    );
    assert_eq!(v["entry"]["id"], "u-list-1");
    assert_eq!(v["entry"]["email"], "u-list-1@acme.example");
    let r = call(&s, "GET", "/api/logins/codex/acct-list-1/credentials", "");
    assert_eq!(r.status, 200);
    let v = body(&r);
    assert_eq!(v["credentials"]["tokens"]["account_id"], "acct-list-1");
    assert_eq!(v["entry"]["kind"], "codex");
    for p in [
        "/api/logins/claude/nobody/credentials",
        "/api/logins/codex/nobody/credentials",
    ] {
        assert_eq!(call(&s, "GET", p, "").status, 404, "{p}");
    }
}

#[test]
fn a_sign_in_is_kept_only_when_newer() {
    let _h = setup();
    let s = server();
    let id = "u-put-1";
    let put = |cred: &Value, version: i64, entry: Value| {
        let b = json!({"version": version, "credentials": cred, "entry": entry});
        call(
            &s,
            "PUT",
            &format!("/api/logins/claude/{id}/credentials"),
            &b.to_string(),
        )
    };
    let entry = serde_json::to_value(claude_login(id, "put@acme.example")).unwrap();
    // New: kept, and the login is added.
    let r = put(&claude_cred("fake-refresh-p1", 2_000), 2_000, entry.clone());
    assert_eq!(
        (r.status, body(&r)),
        (200, json!({"kept": true, "version": 2_000}))
    );
    assert!(Store::load().config.login(id).is_some());
    // Older: ignored.
    let r = put(&claude_cred("fake-refresh-p0", 1_000), 1_000, entry.clone());
    assert_eq!(body(&r), json!({"kept": false, "version": 2_000}));
    // Newer, twice: the second is the one held already.
    for kept in [true, false] {
        let r = put(&claude_cred("fake-refresh-p2", 3_000), 3_000, entry.clone());
        assert_eq!(body(&r), json!({"kept": kept, "version": 3_000}));
    }
    let held: Value = serde_json::from_slice(&rush_state::vault().get(id).unwrap()).unwrap();
    assert_eq!(held["claudeAiOauth"]["refreshToken"], "fake-refresh-p2");

    // A login with a home of its own: the home is written too, its MCP
    // servers' logins kept.
    let home = rush_claude::home::home_of(id);
    std::fs::create_dir_all(&home.config_dir).unwrap();
    rush_claude::login::write_creds(
        &home,
        br#"{"claudeAiOauth":{"refreshToken":"fake-refresh-p2","expiresAt":3000},"mcpOAuth":{"m":{"accessToken":"fake-mcp"}}}"#,
    )
    .unwrap();
    let r = put(&claude_cred("fake-refresh-p3", 4_000), 4_000, entry.clone());
    assert_eq!(body(&r)["kept"], true);
    let live: Value =
        serde_json::from_slice(&rush_claude::login::read_creds(&home).unwrap()).unwrap();
    assert_eq!(live["claudeAiOauth"]["refreshToken"], "fake-refresh-p3");
    assert_eq!(live["mcpOAuth"]["m"]["accessToken"], "fake-mcp");
    let _ = rush_claude::home::remove_home(&home);

    // Bad input.
    let codex_put = |path: &str, b: Value| call(&s, "PUT", path, &b.to_string());
    let ok = claude_cred("fake-refresh-p9", 9_000);
    for (what, path, b) in [
        (
            "unknown provider",
            "/api/logins/gemini/x/credentials".to_string(),
            json!({"version": 9_000, "credentials": ok, "entry": entry}),
        ),
        (
            "an id unsafe for a path",
            "/api/logins/claude/bad!id/credentials".to_string(),
            json!({"version": 9_000, "credentials": ok, "entry": entry}),
        ),
        (
            "no refresh token",
            format!("/api/logins/claude/{id}/credentials"),
            json!({"version": 9_000, "credentials": {"claudeAiOauth": {"expiresAt": 9_000}}, "entry": entry}),
        ),
        (
            "another login's entry",
            format!("/api/logins/claude/{id}/credentials"),
            json!({"version": 9_000, "credentials": ok, "entry": {"id": "someone-else"}}),
        ),
        (
            "a version not the credentials'",
            format!("/api/logins/claude/{id}/credentials"),
            json!({"version": 9_001, "credentials": ok, "entry": entry}),
        ),
        (
            "not JSON",
            format!("/api/logins/claude/{id}/credentials"),
            json!("nope"),
        ),
        (
            "another codex account's auth.json",
            "/api/logins/codex/acct-a/credentials".to_string(),
            json!({"version": 0, "credentials": codex_auth("acct-b", "fake-r", ""), "entry": {"id": "acct-a"}}),
        ),
    ] {
        assert_eq!(codex_put(&path, b).status, 400, "{what}");
    }
    let r = put(&ok, 9_000, entry);
    assert_eq!(body(&r)["kept"], true, "still takes a good one");
}

#[test]
fn a_browsers_cookie_never_reaches_the_logins() {
    let _h = setup();
    let s = server();
    for (path, method) in [
        ("/api/logins", "GET"),
        ("/api/logins/claude/start", "POST"),
        ("/m/peer/api/logins", "GET"),
    ] {
        let r = Request::new(method, path)
            .with_header("Host", "rush.test")
            .with_header("Origin", "http://rush.test")
            .with_header("Content-Type", "application/json")
            .with_header("Cookie", &format!("rush_token={TOKEN}"))
            .with_body("{}");
        assert_eq!(s.handler()(&r).status, 403, "{method} {path}");
    }
    assert_eq!(call(&s, "GET", "/api/logins", "").status, 200);
}

#[test]
fn use_and_delete_move_new_sessions() {
    let _h = setup();
    let s = server();
    keep_claude(
        "u-use-a",
        &claude_cred("fake-refresh-ua", 1_900_000_000_000),
    );
    keep_claude(
        "u-use-b",
        &claude_cred("fake-refresh-ub", 1_900_000_000_000),
    );
    assert_eq!(
        call(&s, "POST", "/api/logins/claude/u-use-a/use", "").status,
        204
    );
    assert_eq!(rush_claude::home::using(), "u-use-a");
    assert!(rush_claude::home::has_home(&rush_claude::home::home_of(
        "u-use-a"
    )));
    assert_eq!(
        listed(&body(&call(&s, "GET", "/api/logins", "")), "u-use-a")["inUse"],
        true
    );
    assert_eq!(
        call(&s, "POST", "/api/logins/claude/nobody/use", "").status,
        404
    );
    // Deleting the one in use moves new sessions to the other first.
    for _ in 0..2 {
        assert_eq!(
            call(&s, "DELETE", "/api/logins/claude/u-use-a", "").status,
            204
        );
    }
    assert_eq!(rush_claude::home::using(), "u-use-b");
    assert!(Store::load().config.login("u-use-a").is_none());
    assert!(rush_state::vault().get("u-use-a").is_err());
    assert!(!rush_claude::home::home_of("u-use-a").config_dir.exists());

    // Codex: the account's auth.json goes into Codex's home.
    let home = rush_codex::gateway::home();
    std::fs::create_dir_all(&home).unwrap();
    let a = codex_auth("acct-use-a", "fake-r-a", "2026-01-01T00:00:00Z");
    keep_codex("acct-use-a", &a);
    keep_codex(
        "acct-use-b",
        &codex_auth("acct-use-b", "fake-r-b", "2026-01-01T00:00:00Z"),
    );
    std::fs::write(home.join("auth.json"), serde_json::to_vec(&a).unwrap()).unwrap();
    assert_eq!(
        call(&s, "POST", "/api/logins/codex/acct-use-b/use", "").status,
        204
    );
    assert_eq!(
        rush_codex::gateway::live_id().as_deref(),
        Some("acct-use-b")
    );
    assert_eq!(
        Store::load().config.using.get("codex").map(String::as_str),
        Some("acct-use-b")
    );
    assert_eq!(
        call(&s, "DELETE", "/api/logins/codex/acct-use-b", "").status,
        204
    );
    assert_eq!(
        rush_codex::gateway::live_id().as_deref(),
        Some("acct-use-a")
    );
    assert!(rush_state::vault().get("codex:acct-use-b").is_err());
    let cfg = Store::load().config;
    assert_eq!(cfg.sign_ins_of("codex").len(), 1);
    assert_eq!(
        cfg.using.get("codex").map(String::as_str),
        Some("acct-use-a")
    );
}

#[test]
fn renew_refreshes_now_and_says_when_revoked() {
    let _h = setup();
    let s = server();
    let (url, asked) = fake(vec![(
        "/token",
        200,
        r#"{"access_token":"fake-access-r2","refresh_token":"fake-refresh-r2","expires_in":3600}"#
            .into(),
    )]);
    rush_claude::oauth::point_at(&format!("{url}token"), NOWHERE);
    keep_claude("u-renew-1", &claude_cred("fake-refresh-r1", 1_000));
    let r = call(&s, "POST", "/api/logins/claude/u-renew-1/renew", "");
    assert_eq!(r.status, 200);
    let v = body(&r)["version"].as_i64().unwrap();
    assert!((59 * 60_000..=3_600_000).contains(&(v - now())), "{v}");
    let held: Value =
        serde_json::from_slice(&rush_state::vault().get("u-renew-1").unwrap()).unwrap();
    assert_eq!(held["claudeAiOauth"]["refreshToken"], "fake-refresh-r2");
    assert_eq!(held["claudeAiOauth"]["expiresAt"], v);
    let sent: Value = serde_json::from_str(&asked.lock().unwrap()[0].1).unwrap();
    assert_eq!(sent["grant_type"], "refresh_token");
    assert_eq!(sent["refresh_token"], "fake-refresh-r1");

    let (url, _) = fake(vec![(
        "/token",
        400,
        r#"{"error":"invalid_grant","error_description":"Refresh token not found or invalid"}"#
            .into(),
    )]);
    rush_claude::oauth::point_at(&format!("{url}token"), NOWHERE);
    keep_claude("u-renew-2", &claude_cred("fake-refresh-revoked", 1_000));
    let r = call(&s, "POST", "/api/logins/claude/u-renew-2/renew", "");
    assert_eq!((r.status, body(&r)), (409, json!({"error": "revoked"})));
    let v = body(&call(&s, "GET", "/api/logins", ""));
    assert_eq!(listed(&v, "u-renew-2")["signedOut"], true);
    assert_eq!(listed(&v, "u-renew-1")["signedOut"], false);
    assert_eq!(
        call(&s, "POST", "/api/logins/claude/nobody/renew", "").status,
        404
    );

    // Codex, as Codex refreshes its own.
    let answer = json!({"id_token": id_token("renew@acme.example"), "access_token": "fake-codex-new", "refresh_token": "fake-codex-r2"});
    let (url, asked) = fake(vec![("/oauth/token", 200, answer.to_string())]);
    rush_codex::point_at(&format!("{url}oauth/token"));
    keep_codex(
        "acct-renew-1",
        &codex_auth("acct-renew-1", "fake-codex-r1", "2026-01-01T00:00:00Z"),
    );
    let r = call(&s, "POST", "/api/logins/codex/acct-renew-1/renew", "");
    assert_eq!(r.status, 200, "{:?}", body(&r));
    assert!(now() - body(&r)["version"].as_i64().unwrap() < 60_000);
    let held: Value =
        serde_json::from_slice(&rush_state::vault().get("codex:acct-renew-1").unwrap()).unwrap();
    assert_eq!(held["tokens"]["refresh_token"], "fake-codex-r2");
    let sent: Value = serde_json::from_str(&asked.lock().unwrap()[0].1).unwrap();
    assert_eq!(sent["refresh_token"], "fake-codex-r1");
}

/// A query parameter of url.
fn param(url: &str, k: &str) -> String {
    url.split_once('?')
        .unwrap()
        .1
        .split('&')
        .find_map(|kv| kv.strip_prefix(&format!("{k}=")))
        .unwrap_or_else(|| panic!("no {k} in {url}"))
        .to_string()
}

#[test]
fn a_claude_login_is_added_with_the_manual_code_flow() {
    let _h = setup();
    let s = server();
    let r = call(&s, "POST", "/api/logins/claude/start", "");
    assert_eq!(r.status, 200);
    let v = body(&r);
    let (flow, url) = (v["flow"].as_str().unwrap(), v["url"].as_str().unwrap());
    assert!(
        url.starts_with("https://claude.com/cai/oauth/authorize?code=true&"),
        "{url}"
    );
    for (k, want) in [
        ("client_id", "9d1c250a-e61b-44d9-88ed-5944d1962f5e"),
        ("response_type", "code"),
        (
            "redirect_uri",
            "https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback",
        ),
        (
            "scope",
            "org%3Acreate_api_key+user%3Aprofile+user%3Ainference+user%3Asessions%3Aclaude_code+user%3Amcp_servers+user%3Afile_upload",
        ),
        ("code_challenge_method", "S256"),
    ] {
        assert_eq!(param(url, k), want, "{k}");
    }
    let state = param(url, "state");

    let profile = json!({"account": {"uuid": "u-new-1", "email": "new@acme.example", "display_name": "New"}, "organization": {"uuid": "o-1", "name": "ACME", "organization_type": "claude_max", "billing_type": "stripe_subscription"}});
    let (base, asked) = fake(vec![
        (
            "/v1/oauth/token",
            200,
            r#"{"access_token":"fake-access-new","refresh_token":"fake-refresh-new","expires_in":3600,"scope":"user:profile user:inference"}"#.into(),
        ),
        ("/api/oauth/profile", 200, profile.to_string()),
    ]);
    rush_claude::oauth::point_at(
        &format!("{base}v1/oauth/token"),
        &format!("{base}api/oauth/"),
    );
    let finish = |flow: &str, code: &str| {
        call(
            &s,
            "POST",
            "/api/logins/claude/finish",
            &json!({"flow": flow, "code": code}).to_string(),
        )
    };
    assert_eq!(finish("nope", "c").status, 404);
    let r = finish(flow, "the-code#another-state");
    assert_eq!(r.status, 400, "a code of another sign-in's");
    assert!(asked.lock().unwrap().is_empty());
    let r = finish(flow, &format!("the-code#{state}"));
    assert_eq!(r.status, 200, "{:?}", body(&r));
    let l = &body(&r)["login"];
    assert_eq!(l["id"], "u-new-1");
    assert_eq!(l["address"], "new@acme.example");
    assert_eq!(l["plan"], "Max");
    assert_eq!(l["signedOut"], false);

    let asked = asked.lock().unwrap().clone();
    let sent: Value = serde_json::from_str(&asked[0].1).unwrap();
    assert!(asked[0].0.starts_with("POST /v1/oauth/token"), "{asked:?}");
    for (k, want) in [
        ("grant_type", "authorization_code"),
        ("code", "the-code"),
        (
            "redirect_uri",
            "https://platform.claude.com/oauth/code/callback",
        ),
        ("client_id", "9d1c250a-e61b-44d9-88ed-5944d1962f5e"),
        ("state", state.as_str()),
    ] {
        assert_eq!(sent[k], want, "{k}");
    }
    let verifier = sent["code_verifier"].as_str().unwrap();
    assert_eq!(
        param(url, "code_challenge"),
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(sha2::Sha256::digest(verifier.as_bytes())),
        "the challenge is the verifier's"
    );
    assert!(
        asked[1].0.starts_with("GET /api/oauth/profile"),
        "{asked:?}"
    );

    let cfg = Store::load().config;
    let kept = cfg.login("u-new-1").unwrap();
    assert_eq!(
        (kept.email.as_str(), kept.org.as_str()),
        ("new@acme.example", "ACME")
    );
    let cred: Value = serde_json::from_slice(&rush_state::vault().get("u-new-1").unwrap()).unwrap();
    let o = &cred["claudeAiOauth"];
    assert_eq!(o["refreshToken"], "fake-refresh-new");
    assert_eq!(o["scopes"], json!(["user:profile", "user:inference"]));
    assert_eq!(o["subscriptionType"], "max");
    assert_eq!(finish(flow, "the-code").status, 404, "a flow finishes once");

    // A code the token endpoint refuses: a short reason, no token.
    let r = call(&s, "POST", "/api/logins/claude/start", "");
    let flow = body(&r)["flow"].as_str().unwrap().to_string();
    let (base, _) = fake(vec![(
        "/v1/oauth/token",
        400,
        r#"{"error":"invalid_grant","error_description":"fake-secret-detail"}"#.into(),
    )]);
    rush_claude::oauth::point_at(&format!("{base}v1/oauth/token"), NOWHERE);
    let r = finish(&flow, "bad-code");
    assert_eq!(r.status, 400);
    let said = body(&r)["error"].as_str().unwrap().to_string();
    assert!(
        said.contains("invalid_grant") && !said.contains("fake-"),
        "{said}"
    );
}

#[test]
fn a_codex_login_is_added_with_device_auth() {
    let _h = setup();
    let s = server();
    let r = call(&s, "POST", "/api/logins/codex/start", "");
    assert_eq!(
        (r.status, body(&r)),
        (
            409,
            json!({"error": "codex is not installed on this machine"})
        )
    );
    let bin = rush_testenv::root().join("bin").join("codex");
    let auth = codex_auth("acct-device-1", "fake-codex-device", "2026-02-01T00:00:00Z");
    std::fs::write(
        &bin,
        format!(
            "#!/bin/sh\n[ \"$1 $2\" = \"login --device-auth\" ] || exit 2\necho 'Follow these steps to sign in'\necho '   https://auth.acme.example/codex/device'\necho '   WXYZ-9876'\nprintf '%s' '{}' > \"$CODEX_HOME/auth.json\"\n",
            auth
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let r = call(&s, "POST", "/api/logins/codex/start", "");
    let _ = std::fs::remove_file(&bin);
    assert_eq!(r.status, 200, "{:?}", body(&r));
    let v = body(&r);
    assert_eq!(v["url"], "https://auth.acme.example/codex/device");
    assert_eq!(v["code"], "WXYZ-9876");
    let flow = v["flow"].as_str().unwrap();
    let mut got = Value::Null;
    for _ in 0..100 {
        got = body(&call(&s, "GET", &format!("/api/logins/flows/{flow}"), ""));
        if got["state"] != "waiting" {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(got["state"], "done", "{got}");
    assert_eq!(got["login"]["id"], "acct-device-1");
    assert_eq!(got["login"]["address"], "acct-device-1@acme.example");
    let cfg = Store::load().config;
    assert!(
        cfg.sign_ins_of("codex")
            .iter()
            .any(|s| s.id == "acct-device-1")
    );
    let kept: Value =
        serde_json::from_slice(&rush_state::vault().get("codex:acct-device-1").unwrap()).unwrap();
    assert_eq!(kept["tokens"]["refresh_token"], "fake-codex-device");
    assert_eq!(call(&s, "GET", "/api/logins/flows/nope", "").status, 404);
}

/// A reading of a Claude login, made at, fullest at pct.
fn reading(id: &str, pct: f64, at: i64) {
    rush_claude::usage::record_usage(
        &rush_state::dir().join("usage.json"),
        &format!("login:{id}"),
        rush_claude::usage::Usage {
            account_id: id.into(),
            five_hour: rush_claude::usage::Window {
                present: true,
                percent: pct,
                resets_at: at + 3_600_000,
            },
            seven_day: rush_claude::usage::Window {
                present: true,
                percent: pct / 2.0,
                resets_at: at + 5 * 86_400_000,
            },
            fetched_at: at,
            fetched: true,
            ..Default::default()
        },
    )
    .unwrap();
}

#[test]
fn serve_moves_new_sessions_off_a_login_nearly_out() {
    let _h = setup();
    keep_claude(
        "u-sw-a",
        &claude_cred("fake-refresh-swa", 1_900_000_000_000),
    );
    keep_claude(
        "u-sw-b",
        &claude_cred("fake-refresh-swb", 1_900_000_000_000),
    );
    rush_claude::home::set_using("u-sw-a").unwrap();
    let at = now();
    reading("u-sw-a", 99.0, at);
    reading("u-sw-b", 10.0, at);
    let mut sw = Switcher::default();
    let cfg = Store::load().config;
    assert_eq!(
        sw.round(&cfg, at, true),
        vec![("claude".to_string(), "u-sw-b".to_string())]
    );
    assert_eq!(rush_claude::home::using(), "u-sw-b");
    // Not again within ten minutes, whatever the readings say.
    reading("u-sw-b", 99.5, at + 60_000);
    reading("u-sw-a", 1.0, at + 60_000);
    assert!(sw.round(&cfg, at + 60_000, true).is_empty());
    assert_eq!(rush_claude::home::using(), "u-sw-b");
    // A default profile that waits at a limit never moves.
    let mut waits = cfg.clone();
    waits.at_limit = rush_state::setup::AT_LIMIT_WAIT.into();
    reading("u-sw-b", 99.5, at + 11 * 60_000);
    reading("u-sw-a", 1.0, at + 11 * 60_000);
    assert!(sw.round(&waits, at + 11 * 60_000, true).is_empty());
    assert_eq!(
        sw.round(&cfg, at + 11 * 60_000, true),
        vec![("claude".to_string(), "u-sw-a".to_string())]
    );
}

#[test]
fn a_gateway_machine_never_renews_on_a_reading() {
    let _h = setup();
    let (url, asked) = fake(vec![(
        "/",
        200,
        r#"{"access_token":"fake-access-gw","refresh_token":"fake-refresh-gw2","expires_in":3600}"#
            .into(),
    )]);
    rush_claude::oauth::point_at(&format!("{url}token"), &url);
    keep_claude("u-gw-1", &claude_cred("fake-refresh-gw1", 1_000));
    let cfg = Store::load().config;
    rush_state::renewal::set_thread_by_gateway(Some(true));
    let mut sw = Switcher::default();
    sw.round(&cfg, now(), false);
    rush_state::renewal::set_thread_by_gateway(None);
    assert!(
        asked.lock().unwrap().is_empty(),
        "asked: {:?}",
        asked.lock().unwrap()
    );
    let held: Value = serde_json::from_slice(&rush_state::vault().get("u-gw-1").unwrap()).unwrap();
    assert_eq!(held["claudeAiOauth"]["refreshToken"], "fake-refresh-gw1");
    let u = rush_claude::usage::load_fetched_usage(&rush_state::dir().join("usage.json"));
    assert_eq!(
        u.get("login:u-gw-1").map(|f| f.usage.problem.as_str()),
        Some(rush_core::usage::EXPIRED),
        "read, and left expired"
    );
}
