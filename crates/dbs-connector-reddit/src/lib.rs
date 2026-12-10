//! Reddit connector: backs up your *saved* posts and comments (issue
//! #96). Mirrors `dbs.connectors.reddit` in
//! baileyrd/Daily-Backup-System.
//!
//! Saved feeds are private and Reddit offers no OAuth-free REST
//! endpoint for them — but its **cookie-authenticated JSON listings**
//! work with a logged-in browser session: `GET /user/<name>/saved.json`
//! pages through the exact same data the site renders. The reference
//! loads a captured **persistent browser session** (Playwright) and
//! pages the JSON feed with a same-origin `fetch` evaluated **inside a
//! real browser page** on reddit.com — Reddit's edge fingerprints HTTP
//! clients, so a plain HTTP request (even with valid cookies) gets
//! 403'd; only a fetch evaluated in an actual Chromium page carries a
//! genuine TLS/HTTP2 fingerprint and client hints.
//!
//! **Acquisition (issue #187)** shells out to `scripts/acquire.py`
//! (embedded into the binary via `include_str!`, staged to a temp
//! file at run time) through issue #99's
//! `dbs_connector_support::python_launch::run_python_script` — there
//! is no Rust Playwright binding, so the actual browser driving
//! happens in a real Python subprocess, same split
//! `dbs-connector-support`'s module doc-comment describes. That
//! script's only job is browser automation and pagination: it hands
//! back the raw, undecoded `children` the saved-listing API returns,
//! and Rust does the actual record mapping via [`record_from_child`]
//! (below) — the same pure function this connector's tests already
//! exercised against fixture data before #187 existed, now reachable
//! from a real run too. `fetch()` still performs every check that
//! doesn't need a browser first (the `session_dir_env` config is
//! sane, the secret is set, the session directory actually exists on
//! disk) before ever spawning the script.
//!
//! Two consequences shape the design once acquisition exists: there's
//! no server-side `since` filter and no cheap delta (every run walks
//! the whole saved feed), and "un-saving" an item simply removes it
//! from the feed (no trash to poll). So this is a **full-enumeration**
//! source: `supports_incremental = false`, and a full run yields a
//! single [`ReconcileMarker`][dbs_core::ReconcileMarker] covering
//! every live id, unless the walk may be partial: the script did not
//! report reaching the listing's end (`max_pages` stopped it), or the
//! walk is large enough to have hit Reddit's ~1,000-item listing cap
//! (see `LISTING_CAP_GUARD`).
//!
//! Auth is a **path-valued secret**: `REDDIT_SESSION_DIR` points at
//! the Playwright persistent-context directory holding the logged-in
//! cookies.
//!
//! Reachable from a real `dbs backup reddit` run via the
//! `dbs-connector-reddit` subprocess binary (#164). Acquisition itself
//! is tested only against a fake acquisition-script stub (no real
//! Playwright/network access in CI, same convention
//! `dbs-connector-youtube`'s yt-dlp tests established) — everything
//! else is tested directly against the `Connector` trait and fixture
//! HTTP responses.

use std::cell::RefCell;
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use dbs_connector_support::{
    find_python, run_python_script_echoing, run_python_script_using, step_fetch, EventQueue, Step,
};
use dbs_core::export_profile::ExportProfile;
use dbs_core::parse_iso;
use dbs_core::{
    AuthCapture, BackupItem, Capabilities, Checkpoint, Connector, ConnectorError, Cursor,
    FetchEvent, ItemKind, ManagedHttpClient, MediaRef, ReconcileMarker, RunContext,
};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct RedditConfig {
    /// Optional cross-check only: the account actually backed up is
    /// whichever one the captured session is logged in as.
    pub username: Option<String>,
    pub include_types: Vec<String>,
    pub max_pages: u32,
    pub delay: f64,
    pub headless: bool,
    pub checkpoint_every: u32,
    /// Env var holding the path to the Playwright persistent-context
    /// directory (your logged-in session).
    pub session_dir_env: String,
    /// Opt-in: best-effort fetch of the outbound link a saved *post*
    /// points to (never attempted for comments).
    pub archive_outbound_link: bool,
}

impl Default for RedditConfig {
    fn default() -> Self {
        Self {
            username: None,
            include_types: vec!["post".to_string(), "comment".to_string()],
            max_pages: 100,
            delay: 2.0,
            headless: true,
            checkpoint_every: 200,
            session_dir_env: "REDDIT_SESSION_DIR".to_string(),
            archive_outbound_link: false,
        }
    }
}

pub struct RedditConnector {
    config: RedditConfig,
    secret_keys: Vec<String>,
    item_kinds: Vec<ItemKind>,
    volatile_fields: Vec<String>,
    auth_capture: AuthCapture,
}

impl RedditConnector {
    pub fn new(config: RedditConfig) -> Self {
        Self {
            config,
            secret_keys: vec!["REDDIT_SESSION_DIR".to_string()],
            item_kinds: vec![
                ItemKind {
                    name: "post".to_string(),
                    display_name: "Post".to_string(),
                    description: String::new(),
                },
                ItemKind {
                    name: "comment".to_string(),
                    display_name: "Comment".to_string(),
                    description: String::new(),
                },
            ],
            // Besides the capture timestamp, Reddit's score and
            // comment count tick constantly on live threads — hashing
            // them turns nearly every saved item into a fresh
            // revision each run. We archive content, not live vote
            // metrics.
            volatile_fields: vec![
                "extracted_at".to_string(),
                "score".to_string(),
                "num_comments".to_string(),
            ],
            auth_capture: AuthCapture {
                kind: "browser_session".to_string(),
                secret_key: "REDDIT_SESSION_DIR".to_string(),
                login_url: "https://www.reddit.com/login/".to_string(),
                label: "Reddit login".to_string(),
                target_dir_option: String::new(),
                target_path: String::new(),
                per_source: true,
            },
        }
    }
}

/// Absolutizes a Reddit-relative permalink (`/r/rust/...` ->
/// `https://www.reddit.com/r/rust/...`); leaves an already-absolute
/// URL alone.
fn abs_permalink(permalink: &str) -> String {
    if !permalink.is_empty() && !permalink.starts_with("http") {
        format!("https://www.reddit.com{permalink}")
    } else {
        permalink.to_string()
    }
}

/// Maps one saved-listing child (`t3` post / `t1` comment) to the raw
/// record shape the rest of this connector consumes. `None` for any
/// other listing kind, or a child with no `name` (fullname) to key
/// off of. Public so the knowledge pipeline maps a thread's post and
/// comments the same way (Mill Board #1664).
pub fn record_from_child(child: &Value, extracted_at: &str) -> Option<Value> {
    let kind = child.get("kind").and_then(|v| v.as_str());
    if kind != Some("t3") && kind != Some("t1") {
        return None;
    }
    let d = child.get("data").cloned().unwrap_or(Value::Null);
    let fullname = d
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())?;
    let permalink = abs_permalink(d.get("permalink").and_then(|v| v.as_str()).unwrap_or(""));
    let created = d
        .get("created_utc")
        .and_then(|v| v.as_f64())
        .and_then(|epoch| chrono::DateTime::<chrono::Utc>::from_timestamp(epoch as i64, 0))
        .map(dbs_core::iso_z)
        .unwrap_or_default();
    let subreddit = d
        .get("subreddit_name_prefixed")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let author = d.get("author").and_then(|v| v.as_str()).unwrap_or("");
    let score = d.get("score").and_then(|v| v.as_i64()).unwrap_or(0);

    if kind == Some("t3") {
        let mut outbound = d
            .get("url_overridden_by_dest")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                d.get("url")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("")
            .to_string();
        if outbound == permalink {
            // Self post: "outbound" is just itself.
            outbound.clear();
        }
        let thumb = d.get("thumbnail").and_then(|v| v.as_str()).unwrap_or("");
        // "self"/"default"/"nsfw"/... tokens are not real URLs.
        let thumb = if thumb.starts_with("http") { thumb } else { "" };
        Some(serde_json::json!({
            "id": fullname,
            "item_type": "post",
            "title": d.get("title").and_then(|v| v.as_str()).unwrap_or(""),
            "subreddit": subreddit,
            "author": author,
            "permalink": permalink,
            "url": outbound,
            "score": score,
            "num_comments": d.get("num_comments").and_then(|v| v.as_i64()).unwrap_or(0),
            "flair": d.get("link_flair_text").and_then(|v| v.as_str()).unwrap_or(""),
            "created_utc": created,
            "selftext": d.get("selftext").and_then(|v| v.as_str()).unwrap_or(""),
            "comment_body": "",
            "thumbnail": thumb,
            "extracted_at": extracted_at,
        }))
    } else {
        Some(serde_json::json!({
            "id": fullname,
            "item_type": "comment",
            "title": "",
            "subreddit": subreddit,
            "author": author,
            "permalink": permalink,
            "url": "",
            "score": score,
            "num_comments": 0,
            "flair": "",
            "created_utc": created,
            "selftext": "",
            "comment_body": d.get("body").and_then(|v| v.as_str()).unwrap_or(""),
            "thumbnail": "",
            "extracted_at": extracted_at,
        }))
    }
}

/// A minimal MIME → extension map for `maybe_fetch_outbound_link`'s
/// filename. Intentionally local and small: `dbs-connector-support`'s
/// own doc comment defers a shared `ext_for_mime` "to whichever
/// media/export issue actually needs it" — this one only needs a
/// handful of common cases.
fn ext_for_mime(mime: Option<&str>) -> &'static str {
    match mime.map(|m| m.split(';').next().unwrap_or(m).trim()) {
        Some("text/html") => ".html",
        Some("application/pdf") => ".pdf",
        Some("image/jpeg") => ".jpg",
        Some("image/png") => ".png",
        Some("image/gif") => ".gif",
        Some("text/plain") => ".txt",
        Some("application/json") => ".json",
        _ => ".bin",
    }
}

/// Best-effort: fetch the outbound link a saved post points to.
/// Returns `None` on any failure — this must never abort the run,
/// since it's opportunistic enrichment and a dead link / timeout /
/// non-2xx must never fail the backup. A single hop with no header to
/// protect (an arbitrary external site, not Reddit's own API).
fn maybe_fetch_outbound_link(
    http: &RefCell<ManagedHttpClient>,
    ext_id: &str,
    url: &str,
) -> Option<MediaRef> {
    let response = http.borrow_mut().get(url).ok()?;
    if !response.status().is_success() {
        return None;
    }
    let mime = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = response.bytes().ok()?;
    if bytes.is_empty() {
        return None;
    }
    Some(MediaRef {
        url: url.to_string(),
        kind: "archive".to_string(),
        filename: Some(format!("{ext_id}{}", ext_for_mime(mime.as_deref()))),
        mime,
        data: Some(bytes.to_vec()),
    })
}

/// Maps one raw saved-listing record (as produced by
/// [`record_from_child`]) to a `BackupItem`. `None` for a record with
/// no usable id.
fn to_item(
    cfg: &RedditConfig,
    http: Option<&RefCell<ManagedHttpClient>>,
    store_media: bool,
    raw: &Value,
) -> Option<BackupItem> {
    let ext_id = raw
        .get("id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let kind = if raw.get("item_type").and_then(|v| v.as_str()) == Some("comment") {
        "comment"
    } else {
        "post"
    };
    let tags: Vec<String> = [
        raw.get("subreddit").and_then(|v| v.as_str()),
        raw.get("flair").and_then(|v| v.as_str()),
    ]
    .into_iter()
    .flatten()
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    let mut media = Vec::new();
    if let Some(thumb) = raw
        .get("thumbnail")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        media.push(MediaRef {
            url: thumb.to_string(),
            kind: "image".to_string(),
            filename: None,
            mime: None,
            data: None,
        });
    }

    let outbound_url = raw.get("url").and_then(|v| v.as_str()).unwrap_or("");
    let permalink = raw.get("permalink").and_then(|v| v.as_str()).unwrap_or("");
    if cfg.archive_outbound_link
        && store_media
        && kind == "post"
        && !outbound_url.is_empty()
        && outbound_url != permalink
    {
        if let Some(http) = http {
            if let Some(link_media) = maybe_fetch_outbound_link(http, ext_id, outbound_url) {
                media.push(link_media);
            }
        }
    }

    let mut item = BackupItem::new(ext_id, kind, raw.clone()).ok()?;
    item.title = raw
        .get("title")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    item.url = raw
        .get("permalink")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            raw.get("url")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string);
    item.body = raw
        .get("selftext")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            raw.get("comment_body")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string);
    item.tags = tags;
    item.created_at = raw
        .get("created_utc")
        .and_then(|v| v.as_str())
        .and_then(|s| parse_iso(Some(s)));
    item.media = media;
    Some(item)
}

// -- acquisition (Playwright-driven, via a Python subprocess; #187) -----

/// The embedded acquisition script — staged to a temp file at run time
/// and run through `dbs_connector_support::python_launch`. See the
/// module doc-comment for why the actual browser driving happens in a
/// separate Python process rather than in Rust.
const ACQUIRE_SCRIPT: &str = include_str!("../scripts/acquire.py");

/// How long a single acquisition run (browser launch + full saved-feed
/// walk) may take before being abandoned. `max_pages` defaults to 100
/// at `cfg.delay`'s default 2s/page, so a slow account can legitimately
/// take minutes; this is a generous outer bound against a genuinely
/// hung browser, not a tight budget.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(900);

/// Extra time allowed per thread fetched, on top of the delay between
/// requests.
const THREAD_FETCH_ALLOWANCE: Duration = Duration::from_secs(10);

/// The most a run may spend waiting out HTTP 429s; the script's
/// `_RATE_LIMIT_BUDGET`, added to the watchdog so a run recovering from
/// Reddit's rate limit is not abandoned.
const RATE_LIMIT_BUDGET: Duration = Duration::from_secs(420);

/// What the knowledge pipeline asks of the acquisition script (Mill Board
/// #1664, #1665, #1666). The backup asks for `Request::Saved(Walk::default())`:
/// the whole saved feed, no threads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Walk the saved feed, newest first.
    Saved(Walk),
    /// Fetch these saves by fullname, each with its thread (a post from
    /// its own thread, a comment through `/api/info`). Ids Reddit does not
    /// serve come back in [`AcquireOutput::missing`].
    Ids(Vec<String>),
    /// The week's top `per_subreddit` posts of every subscribed
    /// subreddit, each with its thread; posts named in `skip` are left out.
    Followed {
        per_subreddit: usize,
        skip: Vec<String>,
    },
}

impl Request {
    /// The request as the script reads it, or `None` for the backup's
    /// default walk, which needs no request file.
    pub fn to_json(&self) -> Option<Value> {
        match self {
            Request::Saved(walk) if *walk == Walk::default() => None,
            Request::Saved(walk) => Some(serde_json::json!({
                "mode": "saved",
                "skip": walk.skip,
                "threads": walk.threads,
            })),
            Request::Ids(ids) => Some(serde_json::json!({"mode": "ids", "ids": ids})),
            Request::Followed {
                per_subreddit,
                skip,
            } => Some(serde_json::json!({
                "mode": "followed",
                "per_subreddit": per_subreddit,
                "skip": skip,
            })),
        }
    }

    /// Threads the request may fetch at most, for the run's time limit.
    fn thread_bound(&self) -> usize {
        match self {
            Request::Saved(walk) => walk.threads,
            Request::Ids(ids) => ids.len(),
            Request::Followed { per_subreddit, .. } => {
                per_subreddit.saturating_mul(MAX_FOLLOWED_SUBREDDITS)
            }
        }
    }
}

/// Subscribed subreddits `acquire.py` lists at most (its `_MAX_SUBREDDITS`).
const MAX_FOLLOWED_SUBREDDITS: usize = 200;

/// A walk of the saved feed. The default is the backup's walk: the whole
/// feed, no threads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Walk {
    /// Fullnames already ingested: left out of the walk's children. The
    /// walk always goes on to the listing's end (at most ~1,000 saves),
    /// because ingestion order is not save order once a backlog is
    /// imported by id (#1665), so no settled save marks a frontier.
    pub skip: Vec<String>,
    /// Fetch the thread around each of the oldest `threads` children
    /// kept (each child then holds `thread` or `thread_error`).
    pub threads: usize,
}

/// The logged-in account name and every raw listing `children` entry the
/// script returned, undecoded — [`record_from_child`] does the actual
/// mapping.
#[derive(Debug, Default)]
pub struct AcquireOutput {
    pub account: String,
    /// A saved walk's children are newest first, as the saved listing
    /// orders them; an ids request's are in the order asked.
    pub children: Vec<Value>,
    /// The walk reached the listing's end. False when it stopped at
    /// `max_pages`, or when the script did not say (fail safe).
    pub complete: bool,
    /// An ids request's ids that Reddit did not return.
    pub missing: Vec<String>,
    /// A followed request's subscribed subreddits.
    pub subreddits: Vec<String>,
    /// Why a followed request ended early (Reddit's rate limit), keeping
    /// what it had; `None` when it ran to the end.
    pub stopped: Option<String>,
}

/// Whether the acquisition script's progress lines (its stderr) are
/// shown while it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    /// Kept for an error message only: the backup's connector run,
    /// whose stderr pipe nobody reads while it works.
    Quiet,
    /// Echoed line by line as they come: the pipeline's long runs.
    Echo,
}

fn script_error_to_connector_error(kind: &str, message: String) -> ConnectorError {
    match kind {
        "auth" => ConnectorError::Auth(message),
        "rate_limited" => ConnectorError::RateLimited(message),
        "config" => ConnectorError::Config(message),
        _ => ConnectorError::Transient(message),
    }
}

/// Runs the acquisition script under `interpreter` and parses its
/// single line of JSON result (see `scripts/acquire.py`'s own
/// doc-comment for the contract). Split from [`acquire`] so tests can
/// inject a fake interpreter/script instead of a real Python +
/// Playwright + live Reddit session — mirrors the reference's own
/// `_acquire` being overridden in its tests.
fn acquire_using(
    interpreter: &str,
    script: &Path,
    args: &[String],
    timeout: Duration,
    progress: Progress,
) -> Result<AcquireOutput, ConnectorError> {
    let run = match progress {
        Progress::Quiet => run_python_script_using,
        Progress::Echo => run_python_script_echoing,
    };
    let output = run(interpreter, script, args, timeout).map_err(|e| {
        ConnectorError::Transient(format!(
            "reddit: failed to run the saved-feed acquisition script: {e}"
        ))
    })?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let last_line = stdout.lines().last().unwrap_or("").trim();
    if last_line.is_empty() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ConnectorError::Transient(format!(
            "reddit: acquisition script produced no output (exit {:?}); stderr: {}",
            output.status.code(),
            stderr.trim()
        )));
    }
    let parsed: Value = serde_json::from_str(last_line).map_err(|e| {
        ConnectorError::Transient(format!(
            "reddit: acquisition script produced unparseable output ({e}): {last_line}"
        ))
    })?;
    if !parsed.get("ok").and_then(Value::as_bool).unwrap_or(false) {
        let kind = parsed
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("transient");
        let message = parsed
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("reddit: acquisition failed")
            .to_string();
        return Err(script_error_to_connector_error(kind, message));
    }
    // A success without a `children` array is a broken result, not an
    // empty feed: reading it as empty would let the sweep delete every save.
    let children = parsed
        .get("children")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| {
            ConnectorError::Transient(format!(
                "reddit: acquisition script reported success without a children list: {last_line}"
            ))
        })?;
    Ok(AcquireOutput {
        account: parsed
            .get("account")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        children,
        complete: parsed
            .get("complete")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        missing: strings_field(&parsed, "missing"),
        subreddits: strings_field(&parsed, "subreddits"),
        stopped: parsed
            .get("stopped")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

/// A list of strings in the script's result; absent means empty.
fn strings_field(parsed: &Value, key: &str) -> Vec<String> {
    parsed
        .get(key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// The script's positional arguments, in its documented order; the
/// request file is left out for the backup's default walk.
fn script_args(
    session_dir: &str,
    headless: bool,
    max_pages: u32,
    delay: f64,
    request_file: Option<&Path>,
) -> Vec<String> {
    let mut args = vec![
        session_dir.to_string(),
        headless.to_string(),
        max_pages.to_string(),
        delay.to_string(),
    ];
    args.extend(request_file.map(|p| p.to_string_lossy().into_owned()));
    args
}

/// Runs `request` in the session in `session_dir`: stages
/// [`ACQUIRE_SCRIPT`] (and the request, when it has one) to temp files and
/// runs it through whichever interpreter [`find_python`] resolves.
///
/// # Errors
/// The script's own failure kinds (auth, rate limit, config), or a
/// transient error when it cannot run or answers garbage.
pub fn acquire(
    session_dir: &str,
    headless: bool,
    max_pages: u32,
    delay: f64,
    request: &Request,
    progress: Progress,
) -> Result<AcquireOutput, ConnectorError> {
    let interpreter = find_python().ok_or_else(|| {
        ConnectorError::Config(
            "the Reddit connector needs Playwright; install it with `pip install playwright` \
             and run `playwright install chromium` (no python3/python interpreter found on \
             PATH)."
                .to_string(),
        )
    })?;
    let stem = std::env::temp_dir().join(format!(
        "dbs-connector-reddit-acquire-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let script_path = stem.with_extension("py");
    let request_path = stem.with_extension("json");
    let staged = stage(&script_path, ACQUIRE_SCRIPT).and_then(|()| match request.to_json() {
        Some(json) => {
            stage(&request_path, &json.to_string()).map(|()| Some(request_path.as_path()))
        }
        None => Ok(None),
    });
    let result = staged.and_then(|request_file| {
        acquire_using(
            interpreter,
            &script_path,
            &script_args(session_dir, headless, max_pages, delay, request_file),
            acquire_timeout(request, delay),
            progress,
        )
    });
    let _ = std::fs::remove_file(&script_path);
    let _ = std::fs::remove_file(&request_path);
    result
}

fn stage(path: &Path, text: &str) -> Result<(), ConnectorError> {
    std::fs::write(path, text).map_err(|e| {
        ConnectorError::Transient(format!("reddit: failed to stage {}: {e}", path.display()))
    })
}

/// [`ACQUIRE_TIMEOUT`] and [`RATE_LIMIT_BUDGET`], plus time for each
/// thread the request may fetch.
fn acquire_timeout(request: &Request, delay: f64) -> Duration {
    let per_thread = Duration::from_secs_f64(delay.max(0.0)) + THREAD_FETCH_ALLOWANCE;
    let threads = u32::try_from(request.thread_bound()).unwrap_or(u32::MAX);
    per_thread
        .checked_mul(threads)
        .and_then(|t| ACQUIRE_TIMEOUT.checked_add(t))
        .and_then(|t| t.checked_add(RATE_LIMIT_BUDGET))
        .unwrap_or(Duration::MAX)
}

fn bool_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<bool>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    v.as_bool().map(Some).ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a bool, got {v}"))
    })
}

fn string_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<String>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    v.as_str().map(str::to_string).map(Some).ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a string, got {v}"))
    })
}

fn non_negative_f64_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<f64>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let n = v.as_f64().ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a number, got {v}"))
    })?;
    if n < 0.0 {
        return Err(ConnectorError::Config(format!(
            "sources.<name>.{key} must be >= 0, got {n}"
        )));
    }
    Ok(Some(n))
}

fn min_u32_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
    min: u32,
) -> Result<Option<u32>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let n = v.as_u64().ok_or_else(|| {
        ConnectorError::Config(format!(
            "sources.<name>.{key} must be a positive integer, got {v}"
        ))
    })?;
    if n < min as u64 {
        return Err(ConnectorError::Config(format!(
            "sources.<name>.{key} must be >= {min}, got {n}"
        )));
    }
    u32::try_from(n)
        .map(Some)
        .map_err(|_| ConnectorError::Config(format!("sources.<name>.{key} is too large, got {n}")))
}

fn string_array_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<Vec<String>>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let arr = v.as_array().ok_or_else(|| {
        ConnectorError::Config(format!(
            "sources.<name>.{key} must be an array of strings, got {v}"
        ))
    })?;
    let strings = arr
        .iter()
        .map(|entry| {
            entry.as_str().map(str::to_string).ok_or_else(|| {
                ConnectorError::Config(format!(
                    "sources.<name>.{key} entries must be strings, got {entry}"
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(strings))
}

impl Connector for RedditConnector {
    fn type_name(&self) -> &str {
        "reddit"
    }

    fn display_name(&self) -> &str {
        "Reddit (saved)"
    }

    fn description(&self) -> &str {
        "Your saved Reddit posts and comments, via a logged-in browser session."
    }

    fn docs_url(&self) -> &str {
        "https://github.com/baileyrd/reddit_saved_extractor"
    }

    fn setup_hint(&self) -> &str {
        "Click 'Reddit login' to capture a session: a browser opens, you log in, and you CLOSE \
         the window to finish. The account is auto-detected from the session."
    }

    fn secret_keys(&self) -> &[String] {
        &self.secret_keys
    }

    fn wants_managed_http(&self) -> bool {
        // The primary acquisition step is browser-driven and never
        // touches ctx.http; this is only for the opt-in
        // archive_outbound_link feature.
        true
    }

    fn volatile_fields(&self) -> &[String] {
        &self.volatile_fields
    }

    fn item_kinds(&self) -> &[ItemKind] {
        &self.item_kinds
    }

    fn needs_playwright_browser(&self) -> bool {
        true
    }

    fn auth_capture(&self) -> Option<&AuthCapture> {
        Some(&self.auth_capture)
    }

    fn export_profile(&self) -> Option<ExportProfile> {
        Some(ExportProfile {
            // Reddit's real grouping axes are the subreddit and the
            // post flair; both currently land in the flat `tags`
            // list, where they're indistinguishable.
            group_by: vec!["subreddit".to_string(), "flair".to_string()],
            // A post's text is `selftext`; a saved comment's is
            // `comment_body`.
            body_from: vec!["selftext".to_string(), "comment_body".to_string()],
            ..Default::default()
        })
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            supports_incremental: false, // no server-side delta -> every run is full
            supports_full_enumeration: true, // enables the soft-delete reconcile sweep
            supports_native_deletes: false, // un-saves are detected via reconcile only
            produces_media: true,
            media_inline: false,
            items_mutable: true,
            requires_auth: true,
            supports_rate_limit_backoff: false,
            paginated: true,
            concurrency: "serial".to_string(), // drives a real browser
            ..Capabilities::default()
        }
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "username": {
                    "type": "string",
                    "description": "Optional cross-check: expected u/username of the logged-in \
                     Reddit account. Saved feeds are owner-only, so this never changes which \
                     account is actually backed up."
                },
                "include_types": {
                    "type": "array",
                    "items": {"type": "string"},
                    "default": ["post", "comment"],
                    "description": "Saved item kinds to back up (post, comment)."
                },
                "max_pages": {
                    "type": "integer",
                    "minimum": 1,
                    "default": 100,
                    "description": "Maximum saved-listing pages to walk per run."
                },
                "delay": {
                    "type": "number",
                    "minimum": 0,
                    "default": 2.0,
                    "description": "Seconds to wait between saved-listing page fetches."
                },
                "headless": {
                    "type": "boolean",
                    "default": true,
                    "description": "Run the acquisition browser headless."
                },
                "checkpoint_every": {
                    "type": "integer",
                    "minimum": 1,
                    "default": 200,
                    "description": "Emit a checkpoint after this many items are seen."
                },
                "archive_outbound_link": {
                    "type": "boolean",
                    "default": false,
                    "description": "Best-effort fetch of the outbound link a saved post points \
                     to (never attempted for comments)."
                }
            }
        })
    }

    fn configure(
        &mut self,
        options: &std::collections::HashMap<String, Value>,
    ) -> Result<(), ConnectorError> {
        if let Some(v) = string_option(options, "username")? {
            self.config.username = Some(v);
        }
        if let Some(v) = string_array_option(options, "include_types")? {
            self.config.include_types = v;
        }
        if let Some(v) = min_u32_option(options, "max_pages", 1)? {
            self.config.max_pages = v;
        }
        if let Some(v) = non_negative_f64_option(options, "delay")? {
            self.config.delay = v;
        }
        if let Some(v) = bool_option(options, "headless")? {
            self.config.headless = v;
        }
        if let Some(v) = min_u32_option(options, "checkpoint_every", 1)? {
            self.config.checkpoint_every = v;
        }
        if let Some(v) = bool_option(options, "archive_outbound_link")? {
            self.config.archive_outbound_link = v;
        }
        Ok(())
    }

    fn fetch<'a>(
        &'a mut self,
        ctx: &'a RunContext,
    ) -> Box<dyn Iterator<Item = Result<FetchEvent, ConnectorError>> + 'a> {
        let mut out = Vec::new();

        if !self.secret_keys.contains(&self.config.session_dir_env) {
            out.push(Err(ConnectorError::Config(format!(
                "session_dir_env={:?} must be one of the declared secret_keys {:?}; set \
                 REDDIT_SESSION_DIR in your .env to the path of your logged-in Playwright \
                 session directory.",
                self.config.session_dir_env, self.secret_keys
            ))));
            return Box::new(out.into_iter());
        }
        if self.config.archive_outbound_link && !ctx.store_media {
            eprintln!(
                "reddit: archive_outbound_link is set but store_media is off for this source; \
                 no outbound links will be fetched (set store_media = true in dbs.toml to \
                 actually persist them)."
            );
        }
        let session_dir = match ctx.secrets.get(&self.config.session_dir_env) {
            Ok(p) => p.to_string(),
            Err(e) => {
                out.push(Err(e));
                return Box::new(out.into_iter());
            }
        };
        if !std::path::Path::new(&session_dir).exists() {
            out.push(Err(ConnectorError::Config(format!(
                "Reddit session directory {session_dir} does not exist; capture a login once \
                 (the web UI's 'Reddit login' button) to create it."
            ))));
            return Box::new(out.into_iter());
        }

        self.fetch_with_acquire(ctx, session_dir, |dir, headless, pages, delay| {
            acquire(
                dir,
                headless,
                pages,
                delay,
                &Request::Saved(Walk::default()),
                Progress::Quiet,
            )
        })
    }
}

/// Where [`RedditConnector::fetch_with_acquire`] is in a run.
enum Stage {
    /// The saved feed hasn't been acquired yet.
    Acquire(String),
    /// Mapping the acquired children, one per step.
    Children(ChildrenState),
    Done,
}

/// A saved walk at or above this many children is treated as truncated,
/// so its run withholds the reconcile marker.
///
/// Reddit listings, Saved included, stop at about 1,000 items (PRAW's
/// documented limit; Reddit only documents the 100-per-page cap). Past
/// that, the oldest saves silently drop out of the walk, and a marker
/// over only the ids seen would soft-delete saves that still exist. The
/// guard sits a little under 1,000 so a cap that lands slightly early
/// still counts. Below it the walk is complete and un-saves are swept as
/// before; at or above it un-saves are not detected until the feed
/// shrinks again, which is the safe direction for a backup.
const LISTING_CAP_GUARD: usize = 990;

/// A listing child's fullname (`t3_…` / `t1_…`), trimmed: the same key
/// [`to_item`] uses as the item's external id. `None` when it has none.
fn child_fullname(child: &Value) -> Option<&str> {
    child
        .get("data")
        .and_then(|d| d.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Why a walk may have missed saves, or `None` when it provably saw the
/// whole feed: it reached the listing's end, stayed under the cap, and
/// every child it returned has a fullname to keep alive.
fn partial_walk_reason(acquired: &AcquireOutput) -> Option<String> {
    let walked = acquired.children.len();
    let unkeyed = acquired
        .children
        .iter()
        .filter(|c| child_fullname(c).is_none())
        .count();
    if unkeyed > 0 {
        return Some(format!(
            "{unkeyed} of the {walked} saved children had no fullname, so the walk cannot \
             say which saves it saw"
        ));
    }
    if !acquired.complete {
        return Some(format!(
            "the saved walk stopped after {walked} items without reaching the end of the \
             listing (max_pages reached, or completion not reported)"
        ));
    }
    if walked >= LISTING_CAP_GUARD {
        return Some(format!(
            "the saved walk returned {walked} items (>= {LISTING_CAP_GUARD}), so Reddit's \
             ~1,000-item listing cap may have hidden older saves"
        ));
    }
    None
}

/// Progress through the acquired saved feed.
struct ChildrenState {
    acquired: AcquireOutput,
    next: usize,
    extracted_at: String,
    live_ids: HashSet<String>,
    seen: u32,
}

impl RedditConnector {
    /// Everything [`Connector::fetch`] does after its setup checks,
    /// with acquisition injectable so tests can stand in for the
    /// Playwright script.
    ///
    /// Lazy: the first step runs the (single) acquisition; each later
    /// step maps one saved child, which may fetch its outbound link, so
    /// every item reaches the host before the next link is requested.
    fn fetch_with_acquire<'a>(
        &'a self,
        ctx: &'a RunContext,
        session_dir: String,
        acquire: impl Fn(&str, bool, u32, f64) -> Result<AcquireOutput, ConnectorError> + 'a,
    ) -> Box<dyn Iterator<Item = Result<FetchEvent, ConnectorError>> + 'a> {
        let mut stage = Stage::Acquire(session_dir);
        step_fetch(
            move |out| match std::mem::replace(&mut stage, Stage::Done) {
                Stage::Acquire(session_dir) => match self.acquire_feed(&session_dir, &acquire) {
                    Ok(state) => {
                        stage = Stage::Children(state);
                        Step::More
                    }
                    Err(e) => {
                        out.push_back(Err(e));
                        Step::Done
                    }
                },
                Stage::Children(mut state) => {
                    if self.child_step(ctx, &mut state, out) {
                        stage = Stage::Children(state);
                        Step::More
                    } else {
                        Step::Done
                    }
                }
                Stage::Done => Step::Done,
            },
        )
    }

    /// Runs the acquisition and sets up the per-child state.
    fn acquire_feed(
        &self,
        session_dir: &str,
        acquire: &impl Fn(&str, bool, u32, f64) -> Result<AcquireOutput, ConnectorError>,
    ) -> Result<ChildrenState, ConnectorError> {
        let acquired = acquire(
            session_dir,
            self.config.headless,
            self.config.max_pages,
            self.config.delay,
        )?;
        if let Some(username) = &self.config.username {
            if !username.eq_ignore_ascii_case(&acquired.account) {
                eprintln!(
                    "reddit: config username {:?} does not match the logged-in account u/{} — \
                     backing up the logged-in account (saved feeds are owner-only, so the \
                     config value would fetch nothing).",
                    username, acquired.account
                );
            }
        }
        Ok(ChildrenState {
            acquired,
            next: 0,
            extracted_at: dbs_core::iso_z(chrono::Utc::now()),
            live_ids: HashSet::new(),
            seen: 0,
        })
    }

    /// Maps the next saved child, queueing its item (and a checkpoint
    /// every `checkpoint_every` items). Once every child is done, queues
    /// the final checkpoint and the reconcile marker and returns `false`.
    fn child_step(
        &self,
        ctx: &RunContext,
        state: &mut ChildrenState,
        out: &mut EventQueue,
    ) -> bool {
        let Some(child) = state.acquired.children.get(state.next) else {
            self.finish(state, out);
            return false;
        };
        state.next += 1;
        // Record every observed fullname before conversion, so the sweep
        // never deletes a save that is still listed but was skipped here
        // (an unmapped kind, a failed conversion, or out of
        // `include_types` scope). A child with no fullname withholds the
        // marker instead (see `partial_walk_reason`).
        if let Some(fullname) = child_fullname(child) {
            state.live_ids.insert(fullname.to_string());
        }
        let Some(raw) = record_from_child(child, &state.extracted_at) else {
            return true;
        };
        let Some(item) = to_item(&self.config, ctx.http.as_ref(), ctx.store_media, &raw) else {
            return true;
        };
        if !self.config.include_types.is_empty()
            && !self.config.include_types.contains(&item.item_kind)
        {
            return true;
        }
        out.push_back(Ok(FetchEvent::Item(item)));
        state.seen += 1;
        if self.config.checkpoint_every > 0
            && state.seen.is_multiple_of(self.config.checkpoint_every)
        {
            out.push_back(Ok(FetchEvent::Checkpoint(Checkpoint {
                cursor: Cursor {
                    value: serde_json::json!({"items_seen": state.seen}),
                },
                note: format!("after {} items", state.seen),
            })));
        }
        true
    }

    /// Queues the run's final checkpoint and reconcile marker.
    fn finish(&self, state: &mut ChildrenState, out: &mut EventQueue) {
        if state.acquired.children.is_empty() {
            eprintln!(
                "reddit: authenticated as u/{} but the saved feed returned 0 items — either \
                 nothing is saved on this account, or Reddit served an empty listing.",
                state.acquired.account
            );
        }

        out.push_back(Ok(FetchEvent::Checkpoint(Checkpoint {
            cursor: Cursor {
                value: serde_json::json!({"items_seen": state.seen}),
            },
            note: "final".to_string(),
        })));
        if let Some(reason) = partial_walk_reason(&state.acquired) {
            eprintln!(
                "reddit: withholding the reconcile marker: {reason}. A sweep would soft-delete \
                 unseen saves although they are still saved. Un-saves are not detected on \
                 this run."
            );
            return;
        }
        out.push_back(Ok(FetchEvent::ReconcileMarker(ReconcileMarker::new(
            std::mem::take(&mut state.live_ids),
        ))));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbs_core::Secrets;
    use std::collections::HashMap;

    fn ctx_with(
        http: ManagedHttpClient,
        session_dir: Option<&str>,
        store_media: bool,
    ) -> RunContext {
        let mut store = HashMap::new();
        if let Some(d) = session_dir {
            store.insert("REDDIT_SESSION_DIR".to_string(), d.to_string());
        }
        RunContext {
            source_id: 1,
            source_name: "reddit".to_string(),
            cursor: None,
            since: None,
            secrets: Secrets::new(store, vec!["REDDIT_SESSION_DIR".to_string()]),
            run_id: 1,
            mode: "incremental".to_string(),
            full_refresh: false,
            limit: None,
            store_media,
            max_media_bytes: 0,
            download_dir: None,
            items_failed: 0,
            cancel: None,
            http: Some(RefCell::new(http)),
        }
    }

    fn no_sleep_client() -> ManagedHttpClient {
        ManagedHttpClient::with_sleep(reqwest::blocking::Client::new(), |_| {})
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dbs-connector-reddit-test-{label}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn post_child(name: &str, title: &str, permalink: &str, url: &str, thumbnail: &str) -> Value {
        serde_json::json!({
            "kind": "t3",
            "data": {
                "name": name,
                "title": title,
                "subreddit_name_prefixed": "r/rust",
                "author": "someone",
                "permalink": permalink,
                "url": url,
                "url_overridden_by_dest": url,
                "score": 42,
                "num_comments": 3,
                "link_flair_text": "Discussion",
                "created_utc": 1_700_000_000.0,
                "selftext": "",
                "thumbnail": thumbnail,
            }
        })
    }

    fn comment_child(name: &str, body: &str) -> Value {
        serde_json::json!({
            "kind": "t1",
            "data": {
                "name": name,
                "subreddit_name_prefixed": "r/rust",
                "author": "someone",
                "permalink": "/r/rust/comments/abc/x/def/",
                "score": 5,
                "created_utc": 1_700_000_000.0,
                "body": body,
            }
        })
    }

    #[test]
    fn fetch_with_an_undeclared_session_dir_env_is_a_config_error() {
        let config = RedditConfig {
            session_dir_env: "SOME_OTHER_VAR".to_string(),
            ..Default::default()
        };
        let mut connector = RedditConnector::new(config);
        let ctx = ctx_with(no_sleep_client(), None, false);
        let result: Vec<_> = connector.fetch(&ctx).collect();
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0], Err(ConnectorError::Config(_))));
    }

    #[test]
    fn fetch_without_the_session_dir_secret_set_is_an_auth_error() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(no_sleep_client(), None, false);
        let result: Vec<_> = connector.fetch(&ctx).collect();
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0], Err(ConnectorError::Auth(_))));
    }

    #[test]
    fn fetch_with_a_nonexistent_session_dir_is_a_config_error() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(
            no_sleep_client(),
            Some("/nonexistent/path/that/should/not/exist"),
            false,
        );
        let result: Vec<_> = connector.fetch(&ctx).collect();
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0], Err(ConnectorError::Config(_))));
    }

    /// With a valid (but real-session-less) directory, `fetch()` now
    /// actually runs the acquisition script (#187) instead of
    /// returning a static "blocked" error. It still can't succeed in
    /// a sandbox with no live Playwright/Reddit session, but exactly
    /// what it fails with depends on the environment (no python3 on
    /// `PATH` vs. python3 present but Playwright not installed vs.
    /// Playwright installed but no real browser) — so this only
    /// asserts the environment-independent invariant: a single error
    /// result, nothing yielded.
    #[test]
    fn fetch_with_a_valid_but_empty_session_dir_fails_cleanly() {
        let dir = temp_dir("valid-session");
        let mut connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(no_sleep_client(), Some(&dir.to_string_lossy()), false);
        let result: Vec<_> = connector.fetch(&ctx).collect();
        assert_eq!(result.len(), 1, "{result:?}");
        assert!(result[0].is_err(), "{result:?}");
    }

    fn fake_acquire(
        children: Vec<Value>,
    ) -> impl Fn(&str, bool, u32, f64) -> Result<AcquireOutput, ConnectorError> {
        fake_walk(children, true)
    }

    /// A fake acquisition whose walk did (`complete`) or did not reach
    /// the listing's end.
    fn fake_walk(
        children: Vec<Value>,
        complete: bool,
    ) -> impl Fn(&str, bool, u32, f64) -> Result<AcquireOutput, ConnectorError> {
        move |_, _, _, _| {
            Ok(AcquireOutput {
                account: "me".to_string(),
                children: children.clone(),
                complete,
                ..AcquireOutput::default()
            })
        }
    }

    #[test]
    fn fetch_with_acquire_yields_items_checkpoints_and_a_marker_covering_filtered_ids() {
        let connector = RedditConnector::new(RedditConfig {
            include_types: vec!["post".to_string()],
            checkpoint_every: 2,
            ..Default::default()
        });
        let ctx = ctx_with(no_sleep_client(), None, false);
        let children = vec![
            post_child("t3_a", "A", "/r/rust/a/", "https://example.com/a", ""),
            comment_child("t1_c", "filtered out"),
            post_child("t3_b", "B", "/r/rust/b/", "https://example.com/b", ""),
            post_child("t3_d", "D", "/r/rust/d/", "https://example.com/d", ""),
        ];
        let evs: Vec<FetchEvent> = connector
            .fetch_with_acquire(&ctx, String::new(), fake_acquire(children))
            .map(|r| r.unwrap())
            .collect();
        let shape: Vec<String> = evs
            .iter()
            .map(|e| match e {
                FetchEvent::Item(i) => format!("item {}", i.external_id()),
                FetchEvent::Checkpoint(cp) => format!("checkpoint {} {}", cp.note, cp.cursor.value),
                FetchEvent::ReconcileMarker(m) => {
                    let mut ids: Vec<_> = m.live_ids.iter().cloned().collect();
                    ids.sort();
                    format!("marker {}", ids.join(","))
                }
            })
            .collect();
        assert_eq!(
            shape,
            vec![
                "item t3_a",
                "item t3_b",
                r#"checkpoint after 2 items {"items_seen":2}"#,
                "item t3_d",
                r#"checkpoint final {"items_seen":3}"#,
                "marker t1_c,t3_a,t3_b,t3_d",
            ]
        );
    }

    /// Runs a complete walk of `n` post children and reports whether
    /// the run ended with a reconcile marker.
    fn walk_emits_marker(n: usize) -> bool {
        walk_of(n, true)
    }

    /// Runs a walk of `n` post children that did or did not reach the
    /// listing's end, checks every item and the final checkpoint still
    /// arrive, and reports whether a reconcile marker was emitted.
    fn walk_of(n: usize, complete: bool) -> bool {
        let connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(no_sleep_client(), None, false);
        let children: Vec<Value> = (0..n)
            .map(|i| {
                let name = format!("t3_{i}");
                post_child(&name, "T", &format!("/r/rust/{i}/"), "", "")
            })
            .collect();
        let evs: Vec<FetchEvent> = connector
            .fetch_with_acquire(&ctx, String::new(), fake_walk(children, complete))
            .map(|r| r.unwrap())
            .collect();
        let items = evs
            .iter()
            .filter(|e| matches!(e, FetchEvent::Item(_)))
            .count();
        assert_eq!(items, n, "every child is still backed up");
        assert!(
            evs.iter()
                .any(|e| matches!(e, FetchEvent::Checkpoint(cp) if cp.note == "final")),
            "the run still queues its final checkpoint"
        );
        evs.iter()
            .any(|e| matches!(e, FetchEvent::ReconcileMarker(_)))
    }

    #[test]
    fn a_walk_just_under_the_listing_cap_guard_emits_the_marker() {
        assert!(walk_emits_marker(LISTING_CAP_GUARD - 1));
    }

    #[test]
    fn a_walk_at_the_listing_cap_guard_withholds_the_marker() {
        assert!(!walk_emits_marker(LISTING_CAP_GUARD));
    }

    #[test]
    fn a_walk_past_the_listing_cap_withholds_the_marker() {
        assert!(!walk_emits_marker(1_000));
    }

    /// The ids in the run's reconcile marker, sorted, or `None` if it
    /// emitted none; with the external ids of the items it emitted.
    fn run_walk(children: Vec<Value>, complete: bool) -> (Vec<String>, Option<Vec<String>>) {
        let connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(no_sleep_client(), None, false);
        let evs: Vec<FetchEvent> = connector
            .fetch_with_acquire(&ctx, String::new(), fake_walk(children, complete))
            .map(|r| r.unwrap())
            .collect();
        let items = evs
            .iter()
            .filter_map(|e| match e {
                FetchEvent::Item(i) => Some(i.external_id().to_string()),
                _ => None,
            })
            .collect();
        let marker = evs.iter().find_map(|e| match e {
            FetchEvent::ReconcileMarker(m) => {
                let mut ids: Vec<String> = m.live_ids.iter().cloned().collect();
                ids.sort();
                Some(ids)
            }
            _ => None,
        });
        (items, marker)
    }

    #[test]
    fn a_complete_walk_keeps_an_observed_but_unconverted_child_alive() {
        let children = vec![
            post_child("t3_a", "A", "/r/rust/a/", "", ""),
            // A listed save this connector does not map: never converted
            // to an item, but its row must survive the sweep.
            serde_json::json!({"kind": "t2", "data": {"name": "t3_q"}}),
        ];
        let (items, marker) = run_walk(children, true);
        assert_eq!(items, vec!["t3_a"]);
        assert_eq!(marker, Some(vec!["t3_a".to_string(), "t3_q".to_string()]));
    }

    #[test]
    fn a_complete_walk_with_a_child_lacking_a_fullname_withholds_the_marker() {
        for unkeyed in [
            serde_json::json!({"kind": "t3", "data": {}}),
            serde_json::json!({"kind": "t3", "data": {"name": "  "}}),
            serde_json::json!({"kind": "t3"}),
        ] {
            let children = vec![post_child("t3_a", "A", "/r/rust/a/", "", ""), unkeyed];
            let (items, marker) = run_walk(children, true);
            assert_eq!(items, vec!["t3_a"], "valid items are still backed up");
            assert_eq!(marker, None);
        }
    }

    #[test]
    fn a_complete_walk_well_under_the_cap_emits_the_marker() {
        assert!(walk_of(200, true));
    }

    #[test]
    fn a_walk_stopped_by_max_pages_under_the_cap_withholds_the_marker() {
        // e.g. max_pages = 2: 200 items seen, more saves past the cursor.
        assert!(!walk_of(200, false));
    }

    #[test]
    fn an_empty_incomplete_walk_withholds_the_marker() {
        assert!(!walk_of(0, false));
    }

    #[test]
    fn fetch_with_acquire_propagates_an_acquisition_error_alone() {
        let connector = RedditConnector::new(RedditConfig::default());
        let ctx = ctx_with(no_sleep_client(), None, false);
        let result: Vec<_> = connector
            .fetch_with_acquire(&ctx, String::new(), |_, _, _, _| {
                Err(ConnectorError::Auth("logged out".to_string()))
            })
            .collect();
        assert_eq!(result.len(), 1, "{result:?}");
        assert!(matches!(result[0], Err(ConnectorError::Auth(_))));
    }

    #[test]
    fn fetch_archives_the_next_outbound_link_only_after_the_previous_item_is_consumed() {
        let mut server = mockito::Server::new();
        let first = server
            .mock("GET", "/first")
            .with_status(200)
            .with_body("one")
            .expect(1)
            .create();
        let second = server
            .mock("GET", "/second")
            .with_status(200)
            .with_body("two")
            .expect(1)
            .create();
        let connector = RedditConnector::new(RedditConfig {
            archive_outbound_link: true,
            ..Default::default()
        });
        let ctx = ctx_with(no_sleep_client(), None, true);
        let children = vec![
            post_child(
                "t3_a",
                "A",
                "/r/rust/a/",
                &format!("{}/first", server.url()),
                "",
            ),
            post_child(
                "t3_b",
                "B",
                "/r/rust/b/",
                &format!("{}/second", server.url()),
                "",
            ),
        ];
        let mut iter = connector.fetch_with_acquire(&ctx, String::new(), fake_acquire(children));

        match iter.next() {
            Some(Ok(FetchEvent::Item(i))) => assert_eq!(i.external_id(), "t3_a"),
            other => panic!("expected the first post, got {other:?}"),
        }
        first.assert();
        assert!(
            !second.matched(),
            "the second outbound link was fetched before the first item was consumed"
        );

        let rest: Vec<_> = iter.map(|r| r.unwrap()).collect();
        second.assert();
        assert!(rest
            .iter()
            .any(|e| matches!(e, FetchEvent::ReconcileMarker(_))));
    }

    // -- acquire_using: exercised against a fake stub "interpreter"
    // (mirrors dbs_connector_support::python_launch's own tests and
    // dbs-connector-youtube's fake-yt-dlp convention) so the JSON
    // result contract between the Python script and this Rust code is
    // tested without needing real Python, Playwright, or network
    // access. ---------------------------------------------------------

    #[cfg(unix)]
    fn write_stub_script(
        dir: &std::path::Path,
        stdout: &str,
        exit_code: i32,
    ) -> std::path::PathBuf {
        let path = dir.join("stub.sh");
        let body = format!("#!/bin/sh\ncat <<'EOF'\n{stdout}\nEOF\nexit {exit_code}\n");
        std::fs::write(&path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    }

    // Shebang scripts only exec on Unix kernels; on Windows there is no
    // `/bin/sh` and no shebang-based exec, so these acquisition tests
    // (which spawn a synthetic shell script) are Unix-only. The
    // production `acquire_using`/subprocess-launching code itself is
    // fully cross-platform.
    #[cfg(unix)]
    #[test]
    fn acquire_using_parses_a_successful_result() {
        let dir = temp_dir("acquire-success");
        let script = write_stub_script(
            &dir,
            r#"{"ok": true, "account": "someone", "children": [{"kind": "t3"}]}"#,
            0,
        );
        let result = acquire_using(
            "/bin/sh",
            &script,
            &script_args("/some/dir", true, 10, 0.0, None),
            Duration::from_secs(5),
            Progress::Quiet,
        )
        .unwrap();
        assert_eq!(result.account, "someone");
        assert_eq!(result.children.len(), 1);
        assert!(
            !result.complete,
            "a result without `complete` counts as incomplete"
        );
    }

    #[cfg(unix)]
    fn acquire_with_complete(dir: &std::path::Path, complete: &str) -> AcquireOutput {
        let script = write_stub_script(
            dir,
            &format!(r#"{{"ok": true, "account": "a", "children": [], "complete": {complete}}}"#),
            0,
        );
        acquire_using(
            "/bin/sh",
            &script,
            &script_args("/some/dir", true, 10, 0.0, None),
            Duration::from_secs(5),
            Progress::Quiet,
        )
        .unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_rejects_a_success_without_a_children_list() {
        let dir = temp_dir("acquire-no-children");
        for body in [
            r#"{"ok": true, "account": "a", "complete": true}"#,
            r#"{"ok": true, "account": "a", "children": null, "complete": true}"#,
            r#"{"ok": true, "account": "a", "children": {}, "complete": true}"#,
        ] {
            let script = write_stub_script(&dir, body, 0);
            let result = acquire_using(
                "/bin/sh",
                &script,
                &script_args("/some/dir", true, 10, 0.0, None),
                Duration::from_secs(5),
                Progress::Quiet,
            );
            assert!(
                matches!(result, Err(ConnectorError::Transient(_))),
                "{body}: {result:?}"
            );
        }
    }

    // -- The real `_walk_saved_json` in scripts/acquire.py, driven by
    // fixture pages through a stubbed `_page_get` (no browser, no
    // network). Reports (children kept, complete). -------------------

    const WALK_DRIVER: &str = r#"
import importlib.util, json, sys
spec = importlib.util.spec_from_file_location("acquire", sys.argv[1])
acq = importlib.util.module_from_spec(spec)
spec.loader.exec_module(acq)
pages = iter(json.loads(sys.argv[3]))
acq._page_get = lambda page, url: (200, next(pages))
skip = frozenset(n for n in sys.argv[4].split(",") if n)
children, complete = acq._walk_saved_json(None, "me", int(sys.argv[2]), 0, skip)
print(json.dumps([[c["data"]["name"] for c in children], complete]))
"#;

    // -- The real `_attach_threads`, answering each thread URL from a
    // map (URL -> [status, body]; any other URL is a 404). Prints the
    // children, or the script's own failure line when it exits. ---------

    const THREADS_DRIVER: &str = r#"
import importlib.util, json, sys
spec = importlib.util.spec_from_file_location("acquire", sys.argv[1])
acq = importlib.util.module_from_spec(spec)
spec.loader.exec_module(acq)
children = json.loads(sys.argv[2])
answers = json.loads(sys.argv[4])
acq._page_get = lambda page, url: tuple(answers.get(url, [404, ""]))
acq._RATE_LIMIT_WAITS = (0, 0)
try:
    acq._attach_threads(None, children, int(sys.argv[3]), 0)
except SystemExit:
    sys.exit(0)
print(json.dumps(children))
"#;

    /// The interpreter for the walk tests, or `None` to skip them on a
    /// dev machine without Python. CI must have one.
    fn python_for_walk_tests() -> Option<&'static str> {
        let python = find_python();
        assert!(
            python.is_some() || std::env::var_os("CI").is_none(),
            "CI needs python3 for the acquire.py walk tests"
        );
        python
    }

    /// Runs the walk over `pages` (raw response bodies) with `max_pages`.
    fn walk_fixture(python: &str, pages: &[&str], max_pages: u32) -> (usize, bool) {
        let (names, complete) = walk_skipping(python, pages, max_pages, &[]);
        (names.len(), complete)
    }

    /// Runs the walk with a `skip` set: (names kept, complete).
    fn walk_skipping(
        python: &str,
        pages: &[&str],
        max_pages: u32,
        skip: &[&str],
    ) -> (Vec<String>, bool) {
        let dir = temp_dir("walk");
        let script = dir.join("acquire.py");
        let driver = dir.join("driver.py");
        std::fs::write(&script, ACQUIRE_SCRIPT).unwrap();
        std::fs::write(&driver, WALK_DRIVER).unwrap();
        let out = std::process::Command::new(python)
            .arg("-I")
            .arg(&driver)
            .arg(&script)
            .arg(max_pages.to_string())
            .arg(serde_json::to_string(pages).unwrap())
            .arg(skip.join(","))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        serde_json::from_slice(&out.stdout).unwrap()
    }

    /// Runs `_attach_threads` over `children` for the oldest `count`,
    /// answering from `answers`; returns what the script printed.
    fn attach_threads(python: &str, children: &Value, count: usize, answers: &Value) -> Value {
        let dir = temp_dir("threads");
        let script = dir.join("acquire.py");
        let driver = dir.join("driver.py");
        std::fs::write(&script, ACQUIRE_SCRIPT).unwrap();
        std::fs::write(&driver, THREADS_DRIVER).unwrap();
        let out = std::process::Command::new(python)
            .arg("-I")
            .arg(&driver)
            .arg(&script)
            .arg(children.to_string())
            .arg(count.to_string())
            .arg(answers.to_string())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        serde_json::from_str(stdout.lines().last().unwrap_or("null")).unwrap()
    }

    #[test]
    fn walk_leaves_out_ingested_saves_and_goes_on_to_the_end() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = listing_page(&["t3_new", "t1_newer"], Some("t1_newer"));
        let second = listing_page(&["t3_more", "t3_seen", "t3_old"], None);
        let (names, complete) = walk_skipping(py, &[&first, &second], 5, &["t3_seen", "t3_gone"]);
        assert_eq!(names, ["t3_new", "t1_newer", "t3_more", "t3_old"]);
        assert!(complete);
    }

    const POST_THREAD: &str =
        "https://www.reddit.com/comments/a1.json?sort=top&limit=10&depth=2&raw_json=1";
    const NEWEST_THREAD: &str =
        "https://www.reddit.com/comments/newest.json?sort=top&limit=10&depth=2&raw_json=1";
    const GONE_THREAD: &str =
        "https://www.reddit.com/comments/priv.json?sort=top&limit=10&depth=2&raw_json=1";
    const COMMENT_THREAD: &str =
        "https://www.reddit.com/comments/p9/_/c2.json?context=8&sort=top&raw_json=1";

    fn saved_children() -> Value {
        serde_json::json!([
            {"kind": "t3", "data": {"name": "t3_newest"}},
            {"kind": "t1", "data": {"name": "t1_c2", "link_id": "t3_p9"}},
            {"kind": "t3", "data": {"name": "t3_a1"}},
            {"kind": "t3", "data": {"name": "t3_gone"}},
            {"kind": "t1", "data": {"name": "t1_x", "link_id": "t3_../evil"}}
        ])
    }

    #[test]
    fn threads_attach_to_the_oldest_children_and_a_missing_one_is_per_item() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let answers = serde_json::json!({
            POST_THREAD: [200, "[{\"kind\": \"Listing\"}, {\"kind\": \"Listing\"}]"],
            COMMENT_THREAD: [200, "[{}, {}]"],
            NEWEST_THREAD: [200, "not json"],
            GONE_THREAD: [403, ""],
        });
        let out = attach_threads(py, &saved_children(), 4, &answers);
        let field = |i: usize, key: &str| out[i].get(key).cloned();
        assert_eq!(
            field(0, "thread"),
            None,
            "newest child is not in the oldest 4"
        );
        assert_eq!(field(0, "thread_error"), None);
        assert!(field(1, "thread").is_some());
        assert!(field(2, "thread").is_some());
        assert!(field(3, "thread_error")
            .unwrap()
            .as_str()
            .unwrap()
            .contains("404"));
        assert!(field(4, "thread_error")
            .unwrap()
            .as_str()
            .unwrap()
            .contains("no post or comment id"));
        assert_eq!(field(3, "thread_gone"), Some(Value::Bool(true)));
        assert_eq!(field(4, "thread_gone"), Some(Value::Bool(true)));

        let all = attach_threads(py, &saved_children(), 5, &answers);
        assert!(all[0]["thread_error"]
            .as_str()
            .unwrap()
            .contains("malformed"));
        assert_eq!(
            all[0].get("thread_gone"),
            None,
            "malformed may pass: not gone"
        );
    }

    #[test]
    fn a_private_subreddit_thread_is_gone_not_a_failed_run() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let children = serde_json::json!([{"kind": "t3", "data": {"name": "t3_priv"}}]);
        let answers = serde_json::json!({ GONE_THREAD: [403, ""] });
        let out = attach_threads(py, &children, 1, &answers);
        assert_eq!(out[0]["thread_gone"], true, "{out}");
        assert!(out[0]["thread_error"].as_str().unwrap().contains("403"));
    }

    #[test]
    fn a_rate_limited_thread_fetch_fails_the_whole_run() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let answers = serde_json::json!({ POST_THREAD: [429, ""] });
        let out = attach_threads(py, &saved_children(), 3, &answers);
        assert_eq!(out["ok"], false);
        assert_eq!(out["kind"], "rate_limited");
    }

    #[test]
    fn no_threads_are_fetched_when_none_are_asked_for() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let out = attach_threads(py, &saved_children(), 0, &serde_json::json!({}));
        assert_eq!(out, saved_children());
    }

    fn listing_page(names: &[&str], after: Option<&str>) -> String {
        let children: Vec<Value> = names
            .iter()
            .map(|n| serde_json::json!({"kind": "t3", "data": {"name": n}}))
            .collect();
        serde_json::json!({"kind": "Listing", "data": {"after": after, "children": children}})
            .to_string()
    }

    // -- The real `_run` for one request, answering each URL from a map
    // (URL -> [status, body], or {"seq": [...]} for one answer a call;
    // any other URL is a 404). Prints the result
    // fields, or the failure line when the script exits. ----------------

    const RUN_DRIVER: &str = r#"
import importlib.util, json, sys
spec = importlib.util.spec_from_file_location("acquire", sys.argv[1])
acq = importlib.util.module_from_spec(spec)
spec.loader.exec_module(acq)
request = json.loads(sys.argv[2])
answers = json.loads(sys.argv[3])
delay = float(sys.argv[4]) if len(sys.argv) > 4 else 0
def page_get(page, url):
    print(f"trace: GET {url}", file=sys.stderr)
    answer = answers.get(url, [404, ""])
    if isinstance(answer, dict):  # {"seq": [...]}: one answer a call, the last repeats
        seq = answer["seq"]
        return tuple(seq.pop(0) if len(seq) > 1 else seq[0])
    return tuple(answer)
acq._page_get = page_get
# The waits are traced, not slept.
acq.time.sleep = lambda seconds: print(f"trace: sleep {seconds}", file=sys.stderr)
try:
    result = acq._run(None, "me", request, 5, delay)
except SystemExit:
    sys.exit(0)
print(json.dumps(result))
"#;

    fn run_request(python: &str, request: &Value, answers: &Value) -> Value {
        run_request_logged(python, request, answers).0
    }

    /// [`run_request`] and the script's stderr (its progress lines).
    fn run_request_logged(python: &str, request: &Value, answers: &Value) -> (Value, String) {
        run_request_paced(python, request, answers, 0.0)
    }

    /// The GETs and sleeps of a run with `delay`, in order, as `GET <url>`
    /// and `sleep <seconds>`.
    fn request_trace(python: &str, request: &Value, answers: &Value, delay: f64) -> Vec<String> {
        let (_, log) = run_request_paced(python, request, answers, delay);
        log.lines()
            .filter_map(|l| l.strip_prefix("trace: "))
            .map(str::to_string)
            .collect()
    }

    /// [`run_request_logged`] with the script's delay set to `delay`.
    fn run_request_paced(
        python: &str,
        request: &Value,
        answers: &Value,
        delay: f64,
    ) -> (Value, String) {
        let dir = temp_dir("run");
        let script = dir.join("acquire.py");
        let driver = dir.join("driver.py");
        std::fs::write(&script, ACQUIRE_SCRIPT).unwrap();
        std::fs::write(&driver, RUN_DRIVER).unwrap();
        let out = std::process::Command::new(python)
            .arg("-I")
            .arg(&driver)
            .arg(&script)
            .arg(request.to_string())
            .arg(answers.to_string())
            .arg(delay.to_string())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let result = serde_json::from_str(stdout.lines().last().unwrap_or("null")).unwrap();
        (result, String::from_utf8_lossy(&out.stderr).into_owned())
    }

    fn names_of(result: &Value) -> Vec<String> {
        result["children"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["data"]["name"].as_str().unwrap().to_string())
            .collect()
    }

    const THREAD_JSON: &str = r#"[{"kind": "Listing"}, {"kind": "Listing"}]"#;

    fn thread_url(id: &str) -> String {
        format!("https://www.reddit.com/comments/{id}.json?sort=top&limit=10&depth=2&raw_json=1")
    }

    #[test]
    fn a_saved_walk_leaves_out_skipped_saves_but_walks_past_them() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = "https://www.reddit.com/user/me/saved.json?limit=100&raw_json=1";
        let answers = serde_json::json!({
            first: [200, listing_page(&["t3_new", "t3_known", "t3_older"], None)],
            thread_url("older"): [200, THREAD_JSON],
        });
        let request = serde_json::json!({"mode": "saved", "skip": ["t3_known"], "threads": 1});
        let result = run_request(py, &request, &answers);
        assert_eq!(names_of(&result), ["t3_new", "t3_older"]);
        assert_eq!(result["complete"], true);
        assert!(result["children"][1]["thread"].is_array(), "{result}");
        assert!(result["children"][0].get("thread").is_none());
    }

    /// A post's thread as Reddit serves it: the post, then its comments.
    fn post_thread(name: &str) -> String {
        serde_json::json!([
            {"kind": "Listing", "data": {"after": null, "children": [
                {"kind": "t3", "data": {"name": name, "title": "a post"}}
            ]}},
            {"kind": "Listing", "data": {"after": null, "children": []}}
        ])
        .to_string()
    }

    #[test]
    fn an_ids_request_takes_posts_from_their_threads_in_the_asked_order() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let comment = "https://www.reddit.com/api/info.json?id=t1_c&raw_json=1";
        let answers = serde_json::json!({
            thread_url("a"): [200, post_thread("t3_a")],
            thread_url("b"): [200, post_thread("t3_b")],
            thread_url("private"): [403, ""],
            thread_url("odd"): [200, post_thread("t3_other")],
            comment: [200, serde_json::json!({"kind": "Listing", "data": {"after": null, "children": [
                {"kind": "t1", "data": {"name": "t1_c", "link_id": "t3_a"}}
            ]}}).to_string()],
            "https://www.reddit.com/comments/a/_/c.json?context=8&sort=top&raw_json=1": [200, THREAD_JSON],
        });
        let request = serde_json::json!({"mode": "ids", "ids":
            ["t3_b", "t3_a", "t3_gone", "t3_private", "t3_odd", "t1_c", "bad id"]});
        let result = run_request(py, &request, &answers);
        assert_eq!(names_of(&result), ["t3_b", "t3_a", "t1_c"]);
        assert_eq!(
            result["missing"],
            serde_json::json!(["t3_gone", "t3_private", "t3_odd", "bad id"])
        );
        assert_eq!(result["children"][0]["data"]["title"], "a post");
        for i in 0..3 {
            assert!(result["children"][i]["thread"].is_array(), "{result}");
        }
    }

    #[test]
    fn an_ids_request_spaces_a_saved_comments_lookup_and_its_thread() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let info = "https://www.reddit.com/api/info.json?id=t1_c&raw_json=1";
        let thread = "https://www.reddit.com/comments/a/_/c.json?context=8&sort=top&raw_json=1";
        let answers = serde_json::json!({
            info: [200, serde_json::json!({"kind": "Listing", "data": {"after": null, "children": [
                {"kind": "t1", "data": {"name": "t1_c", "link_id": "t3_a"}}
            ]}}).to_string()],
            thread: [200, THREAD_JSON],
            thread_url("b"): [200, post_thread("t3_b")],
        });
        let request = serde_json::json!({"mode": "ids", "ids": ["t1_c", "t3_b"]});
        let trace = request_trace(py, &request, &answers, 5.0);
        let expected = [
            format!("GET {info}"),
            "sleep 5.0".to_string(),
            format!("GET {thread}"),
            "sleep 5.0".to_string(),
            format!("GET {}", thread_url("b")),
            "sleep 5.0".to_string(),
        ];
        assert_eq!(trace, expected);
    }

    #[test]
    fn an_ids_request_never_asks_api_info_for_posts() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        // The answer Reddit gave the export's first batch (#1665).
        let info = "https://www.reddit.com/api/info.json?id=t3_a&raw_json=1";
        let answers = serde_json::json!({
            info: [403, ""],
            thread_url("a"): [200, post_thread("t3_a")],
        });
        let request = serde_json::json!({"mode": "ids", "ids": ["t3_a"]});
        assert_eq!(names_of(&run_request(py, &request, &answers)), ["t3_a"]);
    }

    #[test]
    fn a_followed_request_takes_each_subreddits_top_posts_but_skipped_ones() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let subs = serde_json::json!({"kind": "Listing", "data": {"after": null, "children": [
            {"kind": "t5", "data": {"name": "t5_1", "display_name": "rust"}},
            {"kind": "t5", "data": {"name": "t5_2", "display_name": "private_one"}},
            {"kind": "t5", "data": {"name": "t5_3", "display_name": "bad/name"}},
        ]}});
        let answers = serde_json::json!({
            "https://www.reddit.com/subreddits/mine/subscriber.json?limit=100&raw_json=1": [200, subs.to_string()],
            "https://www.reddit.com/r/rust/top.json?t=week&limit=2&raw_json=1":
                [200, listing_page(&["t3_one", "t3_seen", "t3_three"], None)],
            "https://www.reddit.com/r/private_one/top.json?t=week&limit=2&raw_json=1": [403, ""],
            thread_url("one"): [200, THREAD_JSON],
        });
        let request =
            serde_json::json!({"mode": "followed", "per_subreddit": 2, "skip": ["t3_seen"]});
        let (result, log) = run_request_logged(py, &request, &answers);
        assert_eq!(
            result["subreddits"],
            serde_json::json!(["rust", "private_one"])
        );
        for line in [
            "reddit: 2 subscribed subreddits",
            "reddit: r/rust (1/2): 1 new posts",
            "reddit: thread 1/1",
        ] {
            assert!(log.contains(line), "{line:?} not in {log}");
        }
        assert_eq!(
            names_of(&result),
            ["t3_one"],
            "top 2 asked, one of them skipped"
        );
        assert!(result["children"][0]["thread"].is_array());
    }

    #[test]
    fn the_watchdog_covers_the_scripts_whole_rate_limit_budget() {
        let budget = format!("_RATE_LIMIT_BUDGET = {}\n", RATE_LIMIT_BUDGET.as_secs());
        assert!(
            ACQUIRE_SCRIPT.contains(&budget),
            "script and Rust budgets differ"
        );
        let walk = acquire_timeout(&Request::Saved(Walk::default()), 2.0);
        assert_eq!(walk, ACQUIRE_TIMEOUT + RATE_LIMIT_BUDGET);
    }

    #[test]
    fn a_429_is_waited_out_and_retried() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let answers = serde_json::json!({
            thread_url("a"): {"seq": [[429, ""], [429, ""], [200, post_thread("t3_a")]]},
        });
        let result = run_request(
            py,
            &serde_json::json!({"mode": "ids", "ids": ["t3_a"]}),
            &answers,
        );
        assert_eq!(names_of(&result), ["t3_a"]);
        assert!(result["children"][0]["thread"].is_array(), "{result}");
    }

    #[test]
    fn once_the_runs_rate_limit_budget_is_spent_a_429_is_not_waited_out() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let answers = serde_json::json!({
            // 60 + 120 + 240 s spend the whole budget on t3_a ...
            thread_url("a"): {"seq": [[429, ""], [429, ""], [429, ""], [200, post_thread("t3_a")]]},
            // ... so t3_b's first 429 is not waited out.
            thread_url("b"): {"seq": [[429, ""], [200, post_thread("t3_b")]]},
        });
        let result = run_request(
            py,
            &serde_json::json!({"mode": "ids", "ids": ["t3_a", "t3_b"]}),
            &answers,
        );
        assert_eq!(result["ok"], false, "{result}");
        assert_eq!(result["kind"], "rate_limited");
    }

    #[test]
    fn a_429_that_outlasts_the_retries_still_fails_a_saved_walk() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = "https://www.reddit.com/user/me/saved.json?limit=100&raw_json=1";
        let answers = serde_json::json!({ first: [429, ""] });
        let result = run_request(py, &serde_json::json!({"mode": "saved"}), &answers);
        assert_eq!(result["ok"], false, "{result}");
        assert_eq!(result["kind"], "rate_limited");
    }

    #[test]
    fn a_followed_request_keeps_what_it_has_when_the_rate_limit_holds() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let subs = serde_json::json!({"kind": "Listing", "data": {"after": null, "children": [
            {"kind": "t5", "data": {"name": "t5_1", "display_name": "rust"}},
            {"kind": "t5", "data": {"name": "t5_2", "display_name": "golang"}},
        ]}});
        let top = |sub: &str| {
            format!("https://www.reddit.com/r/{sub}/top.json?t=week&limit=3&raw_json=1")
        };
        let answers = serde_json::json!({
            "https://www.reddit.com/subreddits/mine/subscriber.json?limit=100&raw_json=1": [200, subs.to_string()],
            top("rust"): [200, listing_page(&["t3_a", "t3_b", "t3_c"], None)],
            top("golang"): [429, ""],
            thread_url("a"): [200, THREAD_JSON],
            thread_url("b"): [429, ""],
        });
        let request = serde_json::json!({"mode": "followed", "per_subreddit": 3});
        let result = run_request(py, &request, &answers);
        assert_eq!(names_of(&result), ["t3_a", "t3_b", "t3_c"]);
        assert!(result["children"][0]["thread"].is_array(), "{result}");
        for i in [1, 2] {
            let error = result["children"][i]["thread_error"].as_str().unwrap();
            assert!(error.contains("429"), "{result}");
            assert!(result["children"][i].get("thread_gone").is_none());
        }
        let stopped = result["stopped"].as_str().unwrap();
        assert!(stopped.contains("r/golang"), "{stopped}");
    }

    const MALFORMED_PAGES: &[&str] = &[
        "not json",
        "null",
        r#"{"kind": "Listing"}"#,
        r#"{"kind": "Listing", "data": {"children": []}}"#,
        r#"{"kind": "Listing", "data": {"after": null}}"#,
        r#"{"kind": "Listing", "data": {"after": null, "children": {}}}"#,
        r#"{"kind": "Listing", "data": {"after": "", "children": []}}"#,
        r#"{"kind": "Listing", "data": {"after": null, "children": [{"data": {}}]}}"#,
        r#"{"data": {"after": null, "children": []}}"#,
    ];

    #[test]
    fn walk_a_malformed_first_page_is_incomplete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        for bad in MALFORMED_PAGES {
            assert_eq!(walk_fixture(py, &[bad], 5), (0, false), "{bad}");
        }
    }

    #[test]
    fn walk_a_malformed_page_after_a_valid_one_keeps_its_children_and_is_incomplete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = listing_page(&["t3_a", "t3_b"], Some("t3_b"));
        for bad in MALFORMED_PAGES {
            assert_eq!(walk_fixture(py, &[&first, bad], 5), (2, false), "{bad}");
        }
    }

    #[test]
    fn walk_reaching_an_explicit_null_cursor_is_complete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = listing_page(&["t3_a", "t3_b"], Some("t3_b"));
        let last = listing_page(&["t1_c"], None);
        assert_eq!(walk_fixture(py, &[&first, &last], 5), (3, true));
    }

    #[test]
    fn walk_a_well_formed_empty_terminal_listing_is_complete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let empty = listing_page(&[], None);
        assert_eq!(walk_fixture(py, &[&empty], 5), (0, true));
    }

    #[test]
    fn walk_stopped_by_max_pages_is_incomplete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = listing_page(&["t3_a"], Some("t3_a"));
        assert_eq!(walk_fixture(py, &[&first], 1), (1, false));
    }

    #[test]
    fn walk_an_empty_page_with_a_cursor_is_incomplete() {
        let Some(py) = python_for_walk_tests() else {
            return;
        };
        let first = listing_page(&["t3_a"], Some("t3_a"));
        let empty = listing_page(&[], Some("t3_x"));
        assert_eq!(walk_fixture(py, &[&first, &empty], 5), (1, false));
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_reads_the_complete_flag_and_fails_safe_on_a_bad_value() {
        let dir = temp_dir("acquire-complete");
        assert!(acquire_with_complete(&dir, "true").complete);
        assert!(!acquire_with_complete(&dir, "false").complete);
        assert!(!acquire_with_complete(&dir, r#""yes""#).complete);
    }

    #[cfg(unix)]
    fn acquire_with_error_kind(
        dir: &std::path::Path,
        kind: &str,
    ) -> Result<AcquireOutput, ConnectorError> {
        let script = write_stub_script(
            dir,
            &format!(r#"{{"ok": false, "kind": "{kind}", "message": "boom"}}"#),
            1,
        );
        acquire_using(
            "/bin/sh",
            &script,
            &script_args("/some/dir", true, 10, 0.0, None),
            Duration::from_secs(5),
            Progress::Quiet,
        )
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_maps_each_error_kind_to_the_matching_connector_error() {
        let dir = temp_dir("acquire-errors");
        assert!(matches!(
            acquire_with_error_kind(&dir, "auth"),
            Err(ConnectorError::Auth(_))
        ));
        assert!(matches!(
            acquire_with_error_kind(&dir, "config"),
            Err(ConnectorError::Config(_))
        ));
        assert!(matches!(
            acquire_with_error_kind(&dir, "rate_limited"),
            Err(ConnectorError::RateLimited(_))
        ));
        assert!(matches!(
            acquire_with_error_kind(&dir, "something_unrecognized"),
            Err(ConnectorError::Transient(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_treats_unparseable_output_as_transient() {
        let dir = temp_dir("acquire-garbage");
        let script = write_stub_script(&dir, "not json at all", 1);
        let result = acquire_using(
            "/bin/sh",
            &script,
            &script_args("/some/dir", true, 10, 0.0, None),
            Duration::from_secs(5),
            Progress::Quiet,
        );
        match result {
            Err(ConnectorError::Transient(msg)) => assert!(msg.contains("unparseable"), "{msg}"),
            other => panic!("expected a Transient error, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_treats_no_output_as_transient() {
        let dir = temp_dir("acquire-empty");
        let script = dir.join("empty.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 1\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let result = acquire_using(
            "/bin/sh",
            &script,
            &script_args("/some/dir", true, 10, 0.0, None),
            Duration::from_secs(5),
            Progress::Quiet,
        );
        match result {
            Err(ConnectorError::Transient(msg)) => assert!(msg.contains("no output"), "{msg}"),
            other => panic!("expected a Transient error, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn acquire_using_passes_config_through_as_positional_arguments() {
        let dir = temp_dir("acquire-args");
        // Echo the argv it was given back as the "account" field, so
        // the assertion proves session_dir/headless/max_pages/delay
        // all reach the script positionally in that order, then the
        // request file.
        let path = dir.join("echo_args.sh");
        std::fs::write(
            &path,
            "#!/bin/sh\necho \"{\\\"ok\\\": true, \\\"account\\\": \\\"$1|$2|$3|$4|$5\\\", \\
             \\\"children\\\": []}\"\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let request = std::path::Path::new("/tmp/request.json");
        let result = acquire_using(
            "/bin/sh",
            &path,
            &script_args("/my/session/dir", false, 42, 1.5, Some(request)),
            Duration::from_secs(5),
            Progress::Quiet,
        )
        .unwrap();
        assert_eq!(
            result.account,
            "/my/session/dir|false|42|1.5|/tmp/request.json"
        );
        assert!(result.missing.is_empty() && result.subreddits.is_empty());
    }

    #[test]
    fn only_the_backups_default_walk_goes_without_a_request_file() {
        assert_eq!(Request::Saved(Walk::default()).to_json(), None);
        let walk = Request::Saved(Walk {
            skip: vec!["t1_b".to_string()],
            threads: 7,
        });
        assert_eq!(
            walk.to_json(),
            Some(serde_json::json!({"mode": "saved", "skip": ["t1_b"], "threads": 7}))
        );
        assert_eq!(
            Request::Ids(vec!["t3_a".to_string()]).to_json(),
            Some(serde_json::json!({"mode": "ids", "ids": ["t3_a"]}))
        );
        let followed = Request::Followed {
            per_subreddit: 5,
            skip: Vec::new(),
        };
        assert_eq!(followed.thread_bound(), 5 * MAX_FOLLOWED_SUBREDDITS);
        assert_eq!(
            followed.to_json(),
            Some(serde_json::json!({"mode": "followed", "per_subreddit": 5, "skip": []}))
        );
    }

    #[test]
    fn record_from_child_maps_a_post() {
        let child = post_child(
            "t3_abc",
            "Hello Rust",
            "/r/rust/comments/abc/hello_rust/",
            "https://example.com/article",
            "https://thumb.example.com/x.jpg",
        );
        let rec = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        assert_eq!(rec["id"], "t3_abc");
        assert_eq!(rec["item_type"], "post");
        assert_eq!(rec["title"], "Hello Rust");
        assert_eq!(rec["url"], "https://example.com/article");
        assert_eq!(
            rec["permalink"],
            "https://www.reddit.com/r/rust/comments/abc/hello_rust/"
        );
        assert_eq!(rec["thumbnail"], "https://thumb.example.com/x.jpg");
        assert_eq!(rec["created_utc"], "2023-11-14T22:13:20Z");
    }

    /// `BackupItem::raw` is stored in the DB. It is a fixed projection of the
    /// listing, not the upstream object, so credential-looking fields (dummy
    /// values here) that ride along in a response never reach it.
    #[test]
    fn stored_raw_is_a_fixed_projection_that_drops_credential_like_fields() {
        let mut child = post_child(
            "t3_abc",
            "Hello Rust",
            "/r/rust/comments/abc/hello_rust/",
            "https://example.com/article",
            "https://thumb.example.com/x.jpg",
        );
        for (key, value) in [
            ("reddit_session", "dummy-session"),
            ("cookie", "reddit_session=dummy-session"),
            ("access_token", "dummy-token"),
            ("csrf_token", "dummy-csrf"),
            ("authorization", "Bearer dummy-token"),
        ] {
            child["data"][key] = serde_json::json!(value);
            child[key] = serde_json::json!(value);
        }
        let raw = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        let mut keys: Vec<&str> = raw
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "author",
                "comment_body",
                "created_utc",
                "extracted_at",
                "flair",
                "id",
                "item_type",
                "num_comments",
                "permalink",
                "score",
                "selftext",
                "subreddit",
                "thumbnail",
                "title",
                "url"
            ]
        );
        let item = to_item(&RedditConfig::default(), None, false, &raw).unwrap();
        let stored = serde_json::to_string(&item.raw).unwrap();
        assert!(!stored.contains("dummy-"), "{stored}");
    }

    #[test]
    fn record_from_child_maps_a_comment() {
        let child = comment_child("t1_xyz", "great point");
        let rec = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        assert_eq!(rec["id"], "t1_xyz");
        assert_eq!(rec["item_type"], "comment");
        assert_eq!(rec["comment_body"], "great point");
        assert_eq!(rec["title"], "");
    }

    #[test]
    fn record_from_child_skips_a_non_post_comment_listing_kind() {
        let child = serde_json::json!({"kind": "t5", "data": {"name": "t5_sub"}});
        assert!(record_from_child(&child, "2024-06-01T00:00:00Z").is_none());
    }

    #[test]
    fn record_from_child_skips_a_child_with_no_fullname() {
        let child = serde_json::json!({"kind": "t3", "data": {"title": "no name field"}});
        assert!(record_from_child(&child, "2024-06-01T00:00:00Z").is_none());
    }

    #[test]
    fn record_from_child_treats_a_self_post_outbound_url_as_empty() {
        let permalink = "/r/rust/comments/abc/self_post/";
        let child = post_child(
            "t3_self",
            "A self post",
            permalink,
            "https://www.reddit.com/r/rust/comments/abc/self_post/",
            "self",
        );
        let rec = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        assert_eq!(rec["url"], "");
        assert_eq!(rec["thumbnail"], "");
    }

    #[test]
    fn abs_permalink_prefixes_a_relative_path_and_leaves_absolute_urls_alone() {
        assert_eq!(
            abs_permalink("/r/rust/comments/abc/"),
            "https://www.reddit.com/r/rust/comments/abc/"
        );
        assert_eq!(
            abs_permalink("https://www.reddit.com/r/rust/comments/abc/"),
            "https://www.reddit.com/r/rust/comments/abc/"
        );
        assert_eq!(abs_permalink(""), "");
    }

    #[test]
    fn to_item_maps_a_post_record() {
        let child = post_child(
            "t3_abc",
            "Hello Rust",
            "/r/rust/comments/abc/hello_rust/",
            "https://example.com/article",
            "https://thumb.example.com/x.jpg",
        );
        let raw = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        let item = to_item(&RedditConfig::default(), None, false, &raw).unwrap();
        assert_eq!(item.item_kind, "post");
        assert_eq!(item.title.as_deref(), Some("Hello Rust"));
        assert_eq!(
            item.url.as_deref(),
            Some("https://www.reddit.com/r/rust/comments/abc/hello_rust/")
        );
        assert_eq!(
            item.tags,
            vec!["r/rust".to_string(), "Discussion".to_string()]
        );
        assert_eq!(item.media.len(), 1);
        assert_eq!(item.media[0].kind, "image");
    }

    #[test]
    fn to_item_maps_a_comment_record() {
        let child = comment_child("t1_xyz", "great point");
        let raw = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        let item = to_item(&RedditConfig::default(), None, false, &raw).unwrap();
        assert_eq!(item.item_kind, "comment");
        assert_eq!(item.title, None);
        assert_eq!(item.body.as_deref(), Some("great point"));
    }

    #[test]
    fn to_item_rejects_a_record_with_no_id() {
        let raw = serde_json::json!({"item_type": "post", "title": "orphan"});
        assert!(to_item(&RedditConfig::default(), None, false, &raw).is_none());
    }

    #[test]
    fn to_item_fetches_outbound_link_when_enabled_and_store_media_is_on() {
        let mut server = mockito::Server::new();
        let _m = server
            .mock("GET", "/article")
            .with_status(200)
            .with_header("content-type", "text/html")
            .with_body("<html>hi</html>")
            .create();
        let child = post_child(
            "t3_abc",
            "Hello Rust",
            "/r/rust/comments/abc/hello_rust/",
            &format!("{}/article", server.url()),
            "",
        );
        let raw = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        let cfg = RedditConfig {
            archive_outbound_link: true,
            ..Default::default()
        };
        let http = RefCell::new(no_sleep_client());
        let item = to_item(&cfg, Some(&http), true, &raw).unwrap();
        let link_media = item.media.iter().find(|m| m.kind == "archive").unwrap();
        assert_eq!(link_media.filename.as_deref(), Some("t3_abc.html"));
        assert_eq!(
            link_media.data.as_deref(),
            Some(b"<html>hi</html>".as_slice())
        );
    }

    #[test]
    fn to_item_skips_outbound_link_when_store_media_is_off() {
        let server = mockito::Server::new();
        let child = post_child(
            "t3_abc",
            "Hello Rust",
            "/r/rust/comments/abc/hello_rust/",
            &format!("{}/article", server.url()),
            "",
        );
        let raw = record_from_child(&child, "2024-06-01T00:00:00Z").unwrap();
        let cfg = RedditConfig {
            archive_outbound_link: true,
            ..Default::default()
        };
        let http = RefCell::new(no_sleep_client());
        let item = to_item(&cfg, Some(&http), false, &raw).unwrap();
        assert!(!item.media.iter().any(|m| m.kind == "archive"));
    }

    #[test]
    fn ext_for_mime_maps_known_types_and_falls_back_to_bin() {
        assert_eq!(ext_for_mime(Some("text/html; charset=utf-8")), ".html");
        assert_eq!(ext_for_mime(Some("application/pdf")), ".pdf");
        assert_eq!(ext_for_mime(Some("image/weird")), ".bin");
        assert_eq!(ext_for_mime(None), ".bin");
    }

    #[test]
    fn connector_metadata_matches_the_reference() {
        let connector = RedditConnector::new(RedditConfig::default());
        assert_eq!(connector.type_name(), "reddit");
        assert_eq!(connector.secret_keys(), &["REDDIT_SESSION_DIR".to_string()]);
        assert!(connector.wants_managed_http());
        assert!(connector.needs_playwright_browser());
        assert_eq!(connector.item_kinds().len(), 2);
        assert!(connector.capabilities().requires_auth);
        assert!(!connector.capabilities().supports_incremental);
        assert!(connector.capabilities().supports_full_enumeration);
        assert!(!connector.capabilities().supports_native_deletes);
        assert_eq!(connector.capabilities().concurrency, "serial");
        let capture = connector.auth_capture().unwrap();
        assert_eq!(capture.kind, "browser_session");
        assert_eq!(capture.secret_key, "REDDIT_SESSION_DIR");
        assert!(connector.export_profile().is_some());
    }

    #[test]
    fn config_schema_describes_every_key_configure_reads() {
        let connector = RedditConnector::new(RedditConfig::default());
        let schema = connector.config_schema();
        let props = schema["properties"].as_object().unwrap();
        for key in [
            "username",
            "include_types",
            "max_pages",
            "delay",
            "headless",
            "checkpoint_every",
            "archive_outbound_link",
        ] {
            assert!(props.contains_key(key), "missing schema key: {key}");
        }
        assert_eq!(schema["properties"]["max_pages"]["minimum"], 1);
        assert_eq!(schema["properties"]["checkpoint_every"]["minimum"], 1);
        assert_eq!(schema["properties"]["delay"]["minimum"], 0);
    }

    #[test]
    fn configure_applies_every_field_from_options() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let options = HashMap::from([
            ("username".to_string(), serde_json::json!("alice")),
            ("include_types".to_string(), serde_json::json!(["post"])),
            ("max_pages".to_string(), serde_json::json!(10)),
            ("delay".to_string(), serde_json::json!(0.5)),
            ("headless".to_string(), serde_json::json!(false)),
            ("checkpoint_every".to_string(), serde_json::json!(50)),
            ("archive_outbound_link".to_string(), serde_json::json!(true)),
        ]);
        connector.configure(&options).unwrap();
        assert_eq!(connector.config.username, Some("alice".to_string()));
        assert_eq!(connector.config.include_types, vec!["post".to_string()]);
        assert_eq!(connector.config.max_pages, 10);
        assert_eq!(connector.config.delay, 0.5);
        assert!(!connector.config.headless);
        assert_eq!(connector.config.checkpoint_every, 50);
        assert!(connector.config.archive_outbound_link);
    }

    #[test]
    fn configure_with_no_matching_keys_leaves_defaults_untouched() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let defaults = RedditConfig::default();
        connector.configure(&HashMap::new()).unwrap();
        assert_eq!(connector.config.username, defaults.username);
        assert_eq!(connector.config.include_types, defaults.include_types);
        assert_eq!(connector.config.max_pages, defaults.max_pages);
        assert_eq!(connector.config.delay, defaults.delay);
        assert_eq!(connector.config.headless, defaults.headless);
        assert_eq!(connector.config.checkpoint_every, defaults.checkpoint_every);
        assert_eq!(
            connector.config.archive_outbound_link,
            defaults.archive_outbound_link
        );
    }

    #[test]
    fn configure_rejects_a_max_pages_below_1() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let options = HashMap::from([("max_pages".to_string(), serde_json::json!(0))]);
        let err = connector.configure(&options).unwrap_err();
        assert!(matches!(err, ConnectorError::Config(_)));
    }

    #[test]
    fn configure_rejects_a_negative_delay() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let options = HashMap::from([("delay".to_string(), serde_json::json!(-1.0))]);
        let err = connector.configure(&options).unwrap_err();
        assert!(matches!(err, ConnectorError::Config(_)));
    }

    #[test]
    fn configure_rejects_a_checkpoint_every_below_1() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let options = HashMap::from([("checkpoint_every".to_string(), serde_json::json!(0))]);
        let err = connector.configure(&options).unwrap_err();
        assert!(matches!(err, ConnectorError::Config(_)));
    }

    #[test]
    fn configure_rejects_a_non_array_include_types() {
        let mut connector = RedditConnector::new(RedditConfig::default());
        let options = HashMap::from([("include_types".to_string(), serde_json::json!("post"))]);
        let err = connector.configure(&options).unwrap_err();
        assert!(matches!(err, ConnectorError::Config(_)));
    }
}
