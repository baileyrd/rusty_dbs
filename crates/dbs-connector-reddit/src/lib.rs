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

mod acquire;
mod options;
mod record;
#[cfg(test)]
mod tests;

pub use acquire::*;
use options::*;
pub use record::*;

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
                login_cookie: "reddit_session".to_string(),
            },
        }
    }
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
