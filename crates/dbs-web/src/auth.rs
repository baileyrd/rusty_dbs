//! Security gate for the web app: local-only auth, Origin/Host header
//! validation (DNS-rebinding + CSRF defense), and an opt-in bearer
//! token — mirrors the reference's `_security_gate` middleware and its
//! `_host_is_local`/`_origin_is_local`/`_token_ok` helpers in
//! `dbs.web.app` (issue #81).
//!
//! Three checks, applied to every request in order:
//!
//! 1. **Host header** (DNS-rebinding defense): a webpage that tricks a
//!    victim's browser into resolving an attacker-controlled hostname
//!    to `127.0.0.1` reaches this server with that hostname in `Host`.
//!    Without a `--token` configured, only loopback names are accepted
//!    — with one, the token is the gate instead (a real deployment
//!    binding off-loopback needs a real hostname in `Host`, which this
//!    check would otherwise always reject).
//! 2. **Origin header** (CSRF defense) on state-changing requests
//!    (anything but `GET`/`HEAD`/`OPTIONS`) that aren't already
//!    token-authenticated: browsers always send `Origin` on a
//!    cross-origin request; a same-origin request either omits it or
//!    sends a local one. There's no server-side session to bind a
//!    synchronizer token to (the bearer token already serves that
//!    role when configured), so this is the reference's actual CSRF
//!    defense — not a separate issued-and-validated token.
//! 3. **Bearer token**, once `--token` is configured: required on
//!    every `/api` request: `Authorization: Bearer <token>`, or the
//!    `HttpOnly` session cookie `POST /api/login` sets (for
//!    `EventSource`/download links that can't set headers — never a
//!    URL parameter, which would leak into logs, history and
//!    `Referer`). Repeated wrong credentials get `429`. The static SPA
//!    itself stays reachable without one so it can load and prompt for
//!    the token.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use serde_json::json;

/// Hostnames/origins treated as "this machine" — matches the
/// reference's `_LOCAL_HOSTS` exactly, including `testserver`
/// (Starlette's `TestClient` default host; harmless to accept here too
/// since a real attacker can't get an internet-resolvable domain to
/// present as `testserver`).
const LOCAL_HOSTS: &[&str] = &["localhost", "127.0.0.1", "::1", "testserver"];

/// What the security gate enforces for this server instance. `token`
/// mirrors `dbs serve --token`; `None` means the DNS-rebinding Host
/// check is strict (loopback only) and no `/api` request needs a
/// token.
#[derive(Default)]
pub struct SecurityConfig {
    pub token: Option<String>,
    failures: FailureLimiter,
}

impl SecurityConfig {
    pub fn new(token: Option<String>) -> Self {
        Self {
            token,
            failures: FailureLimiter::default(),
        }
    }
}

/// Wrong-credential attempts allowed per client within [`LIMIT_WINDOW`].
const MAX_FAILURES: u32 = 10;
const LIMIT_WINDOW: Duration = Duration::from_secs(60);
/// Most distinct clients the limiter tracks at once.
const MAX_TRACKED: usize = 4096;

/// Session cookie name for a `Host`: suffixed with its port, because
/// cookies aren't port-scoped and two instances on one hostname would
/// otherwise overwrite each other's session.
fn session_cookie_name(host: &str) -> String {
    match host.rsplit_once(':') {
        Some((_, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => {
            format!("dbs_session_{port}")
        }
        _ => "dbs_session".to_string(),
    }
}

/// `true` iff `origin`'s host and port equal the request's `Host`.
fn origin_matches_host(origin: &str, host: &str) -> bool {
    let Some(url) = url::Url::parse(origin).ok() else {
        return false;
    };
    let Some(name) = url.host_str() else {
        return false;
    };
    let authority = match url.port() {
        Some(port) => format!("{name}:{port}"),
        None => name.to_string(),
    };
    authority.eq_ignore_ascii_case(host.trim())
}

/// Brute-force guard: counts rejected credentials per client IP (one
/// shared bucket when the peer address is unknown) in a fixed window.
#[derive(Default)]
struct FailureLimiter(Mutex<Failures>);

type Failures = HashMap<Option<IpAddr>, (u32, Instant)>;

impl FailureLimiter {
    fn map(&self) -> std::sync::MutexGuard<'_, Failures> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The bucket `key` counts in: its own, or the shared unknown-peer
    /// bucket when the table is full of live entries and `key` is new.
    /// Expired entries are swept first (only in that full-and-new case,
    /// so the sweep stays rare), identically for checks and records.
    fn bucket(map: &mut Failures, key: Option<IpAddr>) -> Option<IpAddr> {
        if map.len() < MAX_TRACKED || map.contains_key(&key) {
            return key;
        }
        map.retain(|_, (_, t)| t.elapsed() < LIMIT_WINDOW);
        if map.len() < MAX_TRACKED {
            key
        } else {
            None
        }
    }

    fn is_blocked(&self, key: Option<IpAddr>) -> bool {
        let mut map = self.map();
        let key = Self::bucket(&mut map, key);
        matches!(
            map.get(&key),
            Some((n, t)) if *n >= MAX_FAILURES && t.elapsed() < LIMIT_WINDOW
        )
    }

    /// Counts one failure, bounded in memory and per-failure work (see
    /// [`Self::bucket`]). An expired entry starts a fresh window.
    fn record(&self, key: Option<IpAddr>) {
        let mut map = self.map();
        let key = Self::bucket(&mut map, key);
        let entry = map.entry(key).or_insert((0, Instant::now()));
        if entry.1.elapsed() >= LIMIT_WINDOW {
            *entry = (0, Instant::now());
        }
        entry.0 += 1;
    }
}

/// The `Host` header's hostname, local-ness per [`LOCAL_HOSTS`].
/// Strips a port (`host:port`) or brackets (`[::1]:port`) first, same
/// as the reference's `_host_is_local`.
fn host_is_local(host_header: &str) -> bool {
    let host = host_header.trim().to_ascii_lowercase();
    let host = if let Some(rest) = host.strip_prefix('[') {
        // Bracketed IPv6, e.g. "[::1]:8000" — everything up to the
        // closing bracket.
        rest.split(']').next().unwrap_or(rest)
    } else if host.matches(':').count() == 1 {
        // "name:port" — a bare (unbracketed) IPv6 address has more
        // than one colon, so this doesn't misfire on one.
        host.split(':').next().unwrap_or(&host)
    } else {
        &host
    };
    LOCAL_HOSTS.contains(&host)
}

/// The `Origin` header's hostname, local-ness per [`LOCAL_HOSTS`]. An
/// unparsable Origin is treated as not local (fails closed), same as
/// the reference's `except ValueError: return False`.
fn origin_is_local(origin: &str) -> bool {
    url::Url::parse(origin)
        .ok()
        .and_then(|u| u.host_str().map(|h| LOCAL_HOSTS.contains(&h)))
        .unwrap_or(false)
}

/// Constant-time string comparison — mirrors the reference's use of
/// `hmac.compare_digest` to compare the supplied token against the
/// configured one without leaking its length-prefix match via timing.
fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn bearer_token(headers: &axum::http::HeaderMap) -> Option<String> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    if raw.len() < 7 || !raw[..7].eq_ignore_ascii_case("bearer ") {
        return None;
    }
    Some(raw[7..].trim().to_string())
}

/// Cookie values are hex of the token: any token valid in an
/// `Authorization` header (`;`, `=`, spaces...) stays cookie-safe.
fn hex_encode(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(s: &str) -> Option<String> {
    let bytes = (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

/// The session cookie [`login`] set, if the request carries one.
fn cookie_token(headers: &axum::http::HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';')
        .filter_map(|kv| kv.trim().split_once('='))
        .find(|(k, _)| *k == name)
        .and_then(|(_, v)| hex_decode(v))
}

/// `true` iff both are set, non-empty-supplied, and equal.
fn token_matches(supplied: Option<&str>, configured: Option<&str>) -> bool {
    match (supplied, configured) {
        (Some(s), Some(c)) if !s.is_empty() => constant_time_eq(s, c),
        _ => false,
    }
}

fn json_error(status: StatusCode, detail: &str) -> Response {
    (status, Json(json!({ "detail": detail }))).into_response()
}

/// `POST /api/login`: behind the gate, so reaching it means the bearer
/// token was valid. Sets an `HttpOnly`, `SameSite=Strict` session
/// cookie so `EventSource`, `<img>` and download links authenticate
/// without the token ever appearing in a URL. `Secure` when a TLS
/// proxy says so (`X-Forwarded-Proto: https`). No-op without a token.
pub async fn login(
    State(config): State<Arc<SecurityConfig>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    if let Some(token) = config.token.as_deref() {
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        let name = session_cookie_name(host.unwrap_or(""));
        let https = headers
            .get("x-forwarded-proto")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"https"));
        let secure = if https { "; Secure" } else { "" };
        let token = hex_encode(token);
        let cookie = format!("{name}={token}; Path=/; HttpOnly; SameSite=Strict{secure}");
        if let Ok(value) = header::HeaderValue::from_str(&cookie) {
            response.headers_mut().insert(header::SET_COOKIE, value);
        }
    }
    response
}

/// The security gate, as an [`axum::middleware::from_fn_with_state`]
/// middleware function.
pub async fn security_gate(
    State(config): State<Arc<SecurityConfig>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if config.token.is_none() && !host_is_local(host) {
        return json_error(
            StatusCode::BAD_REQUEST,
            "unrecognized Host header (DNS-rebinding defense) — serve with --token to use a \
             non-local hostname",
        );
    }

    let configured = config.token.as_deref();
    let bearer = bearer_token(request.headers());
    let cookie = cookie_token(request.headers(), &session_cookie_name(host));
    // Only the header proves the caller can set headers, which a
    // cross-site request can't; a cookie is ambient, so cookie-authed
    // writes must be strictly same-origin (Origin == Host).
    let header_ok = token_matches(bearer.as_deref(), configured);
    let cookie_ok = token_matches(cookie.as_deref(), configured);
    let authenticated = header_ok || cookie_ok;

    if !matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) && !header_ok
    {
        let origin = request
            .headers()
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok());
        let allowed = if cookie_ok {
            origin.is_some_and(|o| origin_matches_host(o, host))
        } else {
            origin.is_none_or(origin_is_local)
        };
        if !allowed {
            return json_error(
                StatusCode::FORBIDDEN,
                "cross-origin requests are not allowed",
            );
        }
    }

    if configured.is_some() && request.uri().path().starts_with("/api") {
        let peer = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|c| c.0.ip());
        if config.failures.is_blocked(peer) {
            return json_error(StatusCode::TOO_MANY_REQUESTS, "too many failed attempts");
        }
        if !authenticated {
            if bearer.is_some() || cookie.is_some() {
                config.failures.record(peer);
            }
            return json_error(StatusCode::UNAUTHORIZED, "missing or invalid token");
        }
    }

    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// A tiny app with one `GET`/`POST` route under `/api` and one
    /// outside it, gated by [`security_gate`] — enough to exercise all
    /// three checks over real HTTP without needing a real job/backup
    /// route to hang the test on (same "fake" pattern issue #80's tests
    /// use).
    fn app(config: SecurityConfig) -> Router {
        let config = Arc::new(config);
        Router::new()
            .route("/", get(|| async { "index" }))
            .route(
                "/api/thing",
                get(|| async { "ok" }).post(|| async { "posted" }),
            )
            .layer(axum::middleware::from_fn_with_state(
                config.clone(),
                security_gate,
            ))
            .with_state(config)
    }

    async fn status(router: Router, request: axum::http::Request<Body>) -> StatusCode {
        router.oneshot(request).await.unwrap().status()
    }

    async fn body_of(router: Router, request: axum::http::Request<Body>) -> String {
        let response = router.oneshot(request).await.unwrap();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn a_local_get_with_no_token_configured_succeeds() {
        let req = axum::http::Request::builder()
            .uri("/")
            .header(header::HOST, "127.0.0.1:8000")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            status(app(SecurityConfig::default()), req).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn a_dns_rebound_host_is_rejected_when_no_token_is_configured() {
        let req = axum::http::Request::builder()
            .uri("/")
            .header(header::HOST, "attacker.example")
            .body(Body::empty())
            .unwrap();
        let body = body_of(app(SecurityConfig::default()), req).await;
        assert!(body.contains("DNS-rebinding"), "{body}");
    }

    #[tokio::test]
    async fn a_non_local_host_is_accepted_once_a_token_is_configured() {
        let req = axum::http::Request::builder()
            .uri("/")
            .header(header::HOST, "dbs.example.com")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_cross_origin_post_without_a_token_is_rejected() {
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::ORIGIN, "https://evil.example")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            status(app(SecurityConfig::default()), req).await,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn a_same_origin_post_succeeds() {
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::ORIGIN, "http://127.0.0.1:8000")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            status(app(SecurityConfig::default()), req).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn a_post_with_no_origin_header_is_accepted_local_tools_omit_it() {
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            status(app(SecurityConfig::default()), req).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn an_api_request_with_no_token_is_rejected_once_one_is_configured() {
        let req = axum::http::Request::builder()
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_api_request_with_the_wrong_bearer_token_is_rejected() {
        let req = axum::http::Request::builder()
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::AUTHORIZATION, "Bearer wrong")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_api_request_with_the_right_bearer_token_succeeds() {
        let req = axum::http::Request::builder()
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::AUTHORIZATION, "Bearer secret")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::OK);
    }

    fn secret_app() -> Router {
        app(SecurityConfig::new(Some("secret".to_string())))
    }

    fn get_api(extra: Option<(header::HeaderName, &str)>, uri: &str) -> axum::http::Request<Body> {
        let mut b = axum::http::Request::builder()
            .uri(uri)
            .header(header::HOST, "127.0.0.1:8000");
        if let Some((k, v)) = extra {
            b = b.header(k, v);
        }
        b.body(Body::empty()).unwrap()
    }

    #[tokio::test]
    async fn the_token_as_a_query_param_is_rejected() {
        let req = get_api(None, "/api/thing?token=secret");
        assert_eq!(status(secret_app(), req).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn the_session_cookie_authenticates_a_get() {
        let req = get_api(
            Some((header::COOKIE, "x=1; dbs_session_8000=736563726574")),
            "/api/thing",
        );
        assert_eq!(status(secret_app(), req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_cookie_authenticated_cross_origin_post_is_still_rejected() {
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::ORIGIN, "https://evil.example")
            .header(header::COOKIE, "dbs_session_8000=736563726574")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(secret_app(), req).await, StatusCode::FORBIDDEN);
    }

    fn cookie_post(origin: Option<&str>) -> axum::http::Request<Body> {
        let mut b = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "dbs.example.com:8000")
            .header(header::COOKIE, "dbs_session_8000=736563726574");
        if let Some(o) = origin {
            b = b.header(header::ORIGIN, o);
        }
        b.body(Body::empty()).unwrap()
    }

    #[tokio::test]
    async fn a_cookie_authenticated_post_must_be_exactly_same_origin() {
        let ok = cookie_post(Some("https://dbs.example.com:8000"));
        assert_eq!(status(secret_app(), ok).await, StatusCode::OK);
        // Another local port is not this origin.
        let other_port = cookie_post(Some("http://dbs.example.com:9000"));
        assert_eq!(
            status(secret_app(), other_port).await,
            StatusCode::FORBIDDEN
        );
        // A cookie write with no Origin at all is refused.
        assert_eq!(
            status(secret_app(), cookie_post(None)).await,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn the_session_cookie_is_namespaced_by_port() {
        assert_eq!(session_cookie_name("localhost:8000"), "dbs_session_8000");
        assert_eq!(session_cookie_name("[::1]:9"), "dbs_session_9");
        assert_eq!(session_cookie_name("dbs.example.com"), "dbs_session");
    }

    #[tokio::test]
    async fn a_token_with_cookie_special_characters_round_trips() {
        let token = "a;b=c d";
        let app = app(SecurityConfig::new(Some(token.to_string())));
        let req = get_api(
            Some((
                header::COOKIE,
                &format!("dbs_session_8000={}", hex_encode(token)),
            )),
            "/api/thing",
        );
        assert_eq!(status(app, req).await, StatusCode::OK);
        assert_eq!(hex_decode("zz"), None);
    }

    fn ip(i: u32) -> Option<IpAddr> {
        Some(IpAddr::from(i.to_be_bytes()))
    }

    #[test]
    fn clients_past_capacity_are_still_limited_via_the_shared_bucket() {
        let limiter = FailureLimiter::default();
        for i in 0..MAX_TRACKED as u32 {
            limiter.record(ip(i));
        }
        let newcomer = ip(MAX_TRACKED as u32 + 1);
        for _ in 0..MAX_FAILURES {
            limiter.record(newcomer);
        }
        assert!(limiter.is_blocked(newcomer));
    }

    #[test]
    fn expired_entries_free_capacity_before_the_overflow_bucket_is_used() {
        let limiter = FailureLimiter::default();
        let old = Instant::now() - LIMIT_WINDOW * 2;
        {
            let mut map = limiter.map();
            for i in 0..MAX_TRACKED as u32 {
                map.insert(ip(i), (1, old));
            }
            map.insert(None, (MAX_FAILURES, Instant::now()));
        }
        assert!(!limiter.is_blocked(ip(u32::MAX)));
    }

    #[test]
    fn an_expired_window_restarts_the_count() {
        let limiter = FailureLimiter::default();
        let old = Instant::now() - LIMIT_WINDOW * 2;
        limiter.map().insert(ip(1), (MAX_FAILURES, old));
        assert!(!limiter.is_blocked(ip(1)));
        limiter.record(ip(1));
        assert_eq!(limiter.map()[&ip(1)].0, 1);
        assert!(!limiter.is_blocked(ip(1)));
    }

    #[test]
    fn the_limiter_stays_bounded_under_many_clients() {
        let limiter = FailureLimiter::default();
        for i in 0..(MAX_TRACKED as u32 + 100) {
            limiter.record(Some(IpAddr::from(i.to_be_bytes())));
        }
        assert!(limiter.map().len() <= MAX_TRACKED + 1); // + the shared overflow bucket
    }

    #[tokio::test]
    async fn login_sets_an_httponly_strict_cookie() {
        let router = Router::new()
            .route("/api/login", axum::routing::post(login))
            .with_state(Arc::new(SecurityConfig::new(Some("secret".into()))));
        let req = |proto: Option<&str>| {
            let mut b = axum::http::Request::builder()
                .method(Method::POST)
                .uri("/api/login")
                .header(header::HOST, "127.0.0.1:8000");
            if let Some(p) = proto {
                b = b.header("x-forwarded-proto", p);
            }
            b.body(Body::empty()).unwrap()
        };
        let res = router.clone().oneshot(req(None)).await.unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let cookie = res.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(
            cookie.starts_with("dbs_session_8000=736563726574"),
            "{cookie}"
        );
        assert!(cookie.contains("HttpOnly") && cookie.contains("SameSite=Strict"));
        assert!(!cookie.contains("Secure"));
        let res = router.oneshot(req(Some("https"))).await.unwrap();
        let cookie = res.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(cookie.contains("; Secure"), "{cookie}");
    }

    #[tokio::test]
    async fn repeated_wrong_tokens_are_rate_limited_even_for_the_right_one() {
        let router = secret_app();
        for _ in 0..MAX_FAILURES {
            let req = get_api(Some((header::AUTHORIZATION, "Bearer nope")), "/api/thing");
            assert_eq!(status(router.clone(), req).await, StatusCode::UNAUTHORIZED);
        }
        let req = get_api(Some((header::AUTHORIZATION, "Bearer secret")), "/api/thing");
        assert_eq!(status(router, req).await, StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn requests_with_no_credential_are_not_counted_as_failures() {
        let router = secret_app();
        for _ in 0..(MAX_FAILURES + 2) {
            let req = get_api(None, "/api/thing");
            assert_eq!(status(router.clone(), req).await, StatusCode::UNAUTHORIZED);
        }
        let req = get_api(Some((header::AUTHORIZATION, "Bearer secret")), "/api/thing");
        assert_eq!(status(router, req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_token_authenticated_post_bypasses_the_origin_check_too() {
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri("/api/thing")
            .header(header::HOST, "127.0.0.1:8000")
            .header(header::ORIGIN, "https://evil.example")
            .header(header::AUTHORIZATION, "Bearer secret")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_static_frontend_stays_reachable_without_a_token() {
        let req = axum::http::Request::builder()
            .uri("/")
            .header(header::HOST, "127.0.0.1:8000")
            .body(Body::empty())
            .unwrap();
        let config = SecurityConfig::new(Some("secret".to_string()));
        assert_eq!(status(app(config), req).await, StatusCode::OK);
    }

    #[test]
    fn host_is_local_handles_ports_and_bracketed_ipv6() {
        assert!(host_is_local("127.0.0.1"));
        assert!(host_is_local("127.0.0.1:8000"));
        assert!(host_is_local("localhost:8000"));
        assert!(host_is_local("[::1]:8000"));
        assert!(host_is_local("::1"));
        assert!(!host_is_local("attacker.example"));
        assert!(!host_is_local(""));
    }

    #[test]
    fn origin_is_local_handles_scheme_and_port() {
        assert!(origin_is_local("http://127.0.0.1:8000"));
        assert!(origin_is_local("http://localhost"));
        assert!(!origin_is_local("https://evil.example"));
        assert!(!origin_is_local("not a url"));
    }

    #[test]
    fn constant_time_eq_matches_ordinary_string_equality() {
        assert!(constant_time_eq("secret", "secret"));
        assert!(!constant_time_eq("secret", "wrong"));
        assert!(!constant_time_eq("secret", "secretlonger"));
    }
}
