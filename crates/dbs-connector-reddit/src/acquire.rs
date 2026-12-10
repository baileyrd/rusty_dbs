//! Playwright acquisition (Python subprocess): request, walk, run.

use super::*;

// -- acquisition (Playwright-driven, via a Python subprocess; #187) -----

/// The embedded acquisition script — staged to a temp file at run time
/// and run through `dbs_connector_support::python_launch`. See the
/// module doc-comment for why the actual browser driving happens in a
/// separate Python process rather than in Rust.
pub(super) const ACQUIRE_SCRIPT: &str = include_str!("../scripts/acquire.py");

/// How long a single acquisition run (browser launch + full saved-feed
/// walk) may take before being abandoned. `max_pages` defaults to 100
/// at `cfg.delay`'s default 2s/page, so a slow account can legitimately
/// take minutes; this is a generous outer bound against a genuinely
/// hung browser, not a tight budget.
pub(super) const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(900);

/// Extra time allowed per thread fetched, on top of the delay between
/// requests.
pub(super) const THREAD_FETCH_ALLOWANCE: Duration = Duration::from_secs(10);

/// The most a run may spend waiting out HTTP 429s; the script's
/// `_RATE_LIMIT_BUDGET`, added to the watchdog so a run recovering from
/// Reddit's rate limit is not abandoned.
pub(super) const RATE_LIMIT_BUDGET: Duration = Duration::from_secs(420);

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
    pub(super) fn thread_bound(&self) -> usize {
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
pub(super) const MAX_FOLLOWED_SUBREDDITS: usize = 200;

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

pub(super) fn script_error_to_connector_error(kind: &str, message: String) -> ConnectorError {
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
pub(super) fn acquire_using(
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
pub(super) fn strings_field(parsed: &Value, key: &str) -> Vec<String> {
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
pub(super) fn script_args(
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

pub(super) fn stage(path: &Path, text: &str) -> Result<(), ConnectorError> {
    std::fs::write(path, text).map_err(|e| {
        ConnectorError::Transient(format!("reddit: failed to stage {}: {e}", path.display()))
    })
}

/// [`ACQUIRE_TIMEOUT`] and [`RATE_LIMIT_BUDGET`], plus time for each
/// thread the request may fetch.
pub(super) fn acquire_timeout(request: &Request, delay: f64) -> Duration {
    let per_thread = Duration::from_secs_f64(delay.max(0.0)) + THREAD_FETCH_ALLOWANCE;
    let threads = u32::try_from(request.thread_bound()).unwrap_or(u32::MAX);
    per_thread
        .checked_mul(threads)
        .and_then(|t| ACQUIRE_TIMEOUT.checked_add(t))
        .and_then(|t| t.checked_add(RATE_LIMIT_BUDGET))
        .unwrap_or(Duration::MAX)
}
