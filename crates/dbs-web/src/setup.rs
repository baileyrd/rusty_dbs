//! In-UI setup actions: dependency installation and browser-auth
//! capture, run as background jobs (issue #83) — mirrors the
//! reference's `dbs.web.setup`.
//!
//! **Reuses [`crate::jobs::JobManager`] rather than porting a second
//! job manager.** The reference's `setup.py` defines its own
//! `SetupManager`/`SetupJob` — structurally identical to
//! `dbs.web.jobs.JobManager`/`BackupJob` (same lock/queue/SSE-stream
//! shape, just log lines instead of typed progress events) because
//! Python couldn't easily share one manager across two different
//! per-job payload shapes without more machinery than duplicating it.
//! `JobManager` here already carries an untyped `serde_json::Value` per
//! event, so a setup job's log line is just `json!({"line": line})` —
//! no second manager needed.
//!
//! **Two job kinds:**
//!
//! - [`run_install_job`] is fully real: it derives `pip
//!   install`/`playwright install chromium` steps from a connector's
//!   declared [`dbs_core::Handshake::pip_requirements`]/
//!   [`dbs_core::Handshake::needs_playwright_browser`] (or the fixed
//!   [`playwright_install_commands`] steps directly) and runs them for
//!   real via [`run_commands`], streaming each line to the job.
//! - [`run_capture_job`] is real too: it runs `scripts/capture_login.py`,
//!   which opens a visible browser on the server host at the
//!   connector's login page and saves the session when the person
//!   closes the window (a profile directory for Reddit/Skool, a
//!   `cookies.txt` for YouTube). NotebookLM's login
//!   ([`run_notebooklm_login_job`]) is still a stub.
//!
//! The pure validation/formatting helpers below
//! ([`validate_netscape_cookies`], [`validate_storage_state`],
//! [`to_netscape_cookies`], [`extract_session_zip`]) have no such
//! gap — they're plain data transforms the reference itself calls out
//! as "pure — unit-tested," ported directly.
//!
//! Every function in this module is wired into a real `/api` route
//! (`dbs-web::api`, #175/#177): `install_commands`/`run_install_job`
//! back `/api/connectors/:type/install`, `run_capture_job` backs
//! `/api/connectors/:type/capture` and `/api/sources/:name/capture`,
//! `extract_session_zip`/`validate_netscape_cookies`/
//! `validate_storage_state` back the `/api/*/import` routes, and
//! `research_install_commands`/`run_notebooklm_login_job` back
//! `/api/research/install`/`/api/research/login`.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use dbs_core::browser_profile::{self, LoginCookie};
use dbs_core::process::no_console_window;
use dbs_core::RegisteredConnector;
use serde_json::json;

use crate::jobs::Job;
use crate::remote_view::{RemoteView, FRAME_PREFIX};

/// Finds a Python interpreter on `PATH` — this binary has no
/// `sys.executable` of its own. Mirrors `dbs-cli`'s identical helper
/// for `dbs update-ytdlp` (issue #73); duplicated rather than shared
/// since the two crates don't otherwise depend on each other in that
/// direction and it's a few lines.
fn find_python() -> Option<&'static str> {
    ["python3", "python"].into_iter().find(|candidate| {
        no_console_window(&mut Command::new(candidate))
            .arg("--version")
            .output()
            .is_ok()
    })
}

/// Whether the Playwright Python package is importable (capture needs
/// it). `false` if no Python interpreter is found at all.
pub fn playwright_present() -> bool {
    find_python().is_some_and(playwright_importable)
}

/// Whether `python` can import the Playwright package.
fn playwright_importable(python: &str) -> bool {
    no_console_window(&mut Command::new(python))
        .args(["-c", "import playwright"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Names the Python that runs login capture, for example a virtualenv
/// that already has Playwright. Unset: the first `python3`/`python` on
/// `PATH`.
pub const CAPTURE_PYTHON_ENV: &str = "DBS_CAPTURE_PYTHON";

/// Test-only stand-in for [`CAPTURE_PYTHON_ENV`], so tests never mutate
/// the process environment (`set_var` is unsound under threads).
#[cfg(test)]
pub(crate) static TEST_PYTHON: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The Python to run login capture with: [`CAPTURE_PYTHON_ENV`] if set,
/// else the one on `PATH`.
fn capture_python() -> Option<String> {
    #[cfg(test)]
    if let Some(p) = TEST_PYTHON.get() {
        return Some(p.clone());
    }
    std::env::var(CAPTURE_PYTHON_ENV)
        .ok()
        .filter(|p| !p.trim().is_empty())
        .or_else(|| find_python().map(str::to_string))
}

/// Fixed steps to make browser capture possible, as `(label, argv)`
/// pairs ready for [`run_commands`]. `None` if no Python interpreter
/// is on `PATH` at all — there's nothing to run `pip`/`playwright`
/// through.
pub fn playwright_install_commands() -> Option<Vec<(String, Vec<String>)>> {
    let python = find_python()?;
    Some(vec![
        (
            "pip install playwright".to_string(),
            vec![
                python.to_string(),
                "-m".to_string(),
                "pip".to_string(),
                "install".to_string(),
                "playwright".to_string(),
            ],
        ),
        (
            "playwright install chromium".to_string(),
            vec![
                python.to_string(),
                "-m".to_string(),
                "playwright".to_string(),
                "install".to_string(),
                "chromium".to_string(),
            ],
        ),
    ])
}

/// `pip install yt-dlp` — the one real, already-installable dependency
/// the research pipeline has (`dbs_research::youtube_search`'s
/// yt-dlp-subprocess search). `None` if no Python interpreter is on
/// `PATH` to run `pip` through.
pub fn research_install_commands() -> Option<Vec<(String, Vec<String>)>> {
    let python = find_python()?;
    Some(vec![(
        "pip install yt-dlp".to_string(),
        vec![
            python.to_string(),
            "-m".to_string(),
            "pip".to_string(),
            "install".to_string(),
            "yt-dlp".to_string(),
        ],
    )])
}

/// A [`crate::jobs::JobManager::start`]-compatible NotebookLM login
/// capture job body. Always fails cleanly — same reason and shape as
/// [`run_capture_job`]: a real browser *login* session needs a
/// dedicated capture script this port hasn't written yet (the generic
/// Playwright-subprocess launcher itself, #99, is done).
pub fn run_notebooklm_login_job(job: &Arc<Job>) -> Result<(), String> {
    job.emit(json!({
        "line": "Opening a browser window on the server host for NotebookLM login."
    }));
    Err(
        "browser login capture needs a dedicated Playwright script this port hasn't written \
         yet — run `notebooklm login` on a desktop build of the reference instead, then copy \
         its storage_state.json into <config dir>/.notebooklm/storage_state.json."
            .to_string(),
    )
}

/// The `(label, argv)` steps to make `rc` runnable, derived entirely
/// from its declared handshake metadata. Empty when it declares
/// nothing to install. `None` if no Python interpreter is on `PATH`
/// but `rc` does declare something that would need one.
pub fn install_commands(rc: &RegisteredConnector) -> Option<Vec<(String, Vec<String>)>> {
    let reqs = &rc.handshake.pip_requirements;
    let needs_playwright = rc.handshake.needs_playwright_browser;
    if reqs.is_empty() && !needs_playwright {
        return Some(Vec::new());
    }
    let python = find_python()?;
    let mut steps = Vec::new();
    if !reqs.is_empty() {
        let mut argv = vec![
            python.to_string(),
            "-m".to_string(),
            "pip".to_string(),
            "install".to_string(),
        ];
        argv.extend(reqs.iter().cloned());
        steps.push((format!("pip install {}", reqs.join(" ")), argv));
    }
    if needs_playwright {
        steps.push((
            "playwright install chromium".to_string(),
            vec![
                python.to_string(),
                "-m".to_string(),
                "playwright".to_string(),
                "install".to_string(),
                "chromium".to_string(),
            ],
        ));
    }
    Some(steps)
}

/// Runs each `(label, argv)` step in turn, streaming its merged
/// stdout/stderr to `emit` line by line — mirrors the reference's
/// `run_commands`. Stops and returns `Err` on the first non-zero exit
/// (or a command that fails to launch at all); every step before that
/// has already run for real.
pub fn run_commands(
    commands: &[(String, Vec<String>)],
    mut emit: impl FnMut(String),
) -> Result<(), String> {
    for (label, argv) in commands {
        emit(format!("$ {label}"));
        let [program, args @ ..] = argv.as_slice() else {
            return Err(format!("`{label}` has an empty argv"));
        };
        let output = no_console_window(&mut Command::new(program))
            .args(args)
            .output()
            .map_err(|e| format!("`{label}` failed to launch: {e}"))?;
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            emit(line.to_string());
        }
        for line in String::from_utf8_lossy(&output.stderr).lines() {
            emit(line.to_string());
        }
        if !output.status.success() {
            let code = output
                .status
                .code()
                .map(|c| c.to_string())
                .unwrap_or_else(|| "signal".to_string());
            // Never put tool output in the error: only detect a missing pip and
            // add the fixed diagnostic. The job log still streams the lines.
            let missing_pip =
                String::from_utf8_lossy(&output.stderr).contains("No module named pip");
            let hint = if missing_pip { MISSING_PIP_HINT } else { "" };
            return Err(format!("`{label}` failed (exit {code}){hint}"));
        }
        emit(format!("[ok] {label}"));
    }
    emit("Done.".to_string());
    Ok(())
}

/// A [`crate::jobs::JobManager::start`]-compatible dependency-install
/// job body: runs `commands` via [`run_commands`], emitting each line
/// as `{"line": ...}` on `job`.
pub fn run_install_job(job: &Arc<Job>, commands: &[(String, Vec<String>)]) -> Result<(), String> {
    run_commands(commands, |line| job.emit(json!({ "line": line })))
}

/// Appended to a failed install's error when the Python has no `pip`
/// (common on Debian and Ubuntu hosts).
const MISSING_PIP_HINT: &str = concat!(
    "\n\nThis server's Python has no pip. Make a Python that has Playwright and put it first ",
    "on the PATH that dbs runs with (connector backups use `python3` from PATH too): ",
    "python3 -m venv /opt/dbs-venv && /opt/dbs-venv/bin/pip install playwright && ",
    "/opt/dbs-venv/bin/playwright install --with-deps chromium, then start dbs with ",
    "PATH=/opt/dbs-venv/bin:$PATH (or set DBS_CAPTURE_PYTHON for sign-in alone). If venv is ",
    "missing too, install python3-venv first."
);

/// The login-capture script: opens a visible browser at the login page
/// and saves the session when the person closes the window. See its
/// docstring for the arguments and exit codes.
const CAPTURE_SCRIPT: &str = include_str!("../scripts/capture_login.py");

/// The capture script's exit code for "no browser could be started".
const NO_BROWSER_EXIT: i32 = 3;

/// How long a capture waits for the person to sign in and close the
/// window before it saves the session as it is.
const CAPTURE_TIMEOUT_SECS: u32 = 15 * 60;

/// A [`crate::jobs::JobManager::start`]-compatible browser-auth
/// capture job body: [`capture_login`], with each line emitted as
/// `{"line": ...}` on `job`. With `view`, the browser runs headless and
/// the person drives it through that [`RemoteView`] from the web UI.
pub(crate) fn run_capture_job(
    job: &Arc<Job>,
    spec: &dbs_core::AuthCapture,
    target_path: &Path,
    view: Option<&RemoteView>,
) -> Result<(), String> {
    capture_login_with(
        spec,
        target_path,
        &|line| job.emit(json!({ "line": line })),
        view,
    )
}

/// Opens a visible browser on this machine at `spec.login_url`; when
/// the person closes it, writes what the connector reads to
/// `target_path`:
///
/// - `browser_session`: the browser profile directory itself.
/// - `browser_cookies`: a Netscape `cookies.txt` (what yt-dlp reads).
/// - `browser_storage_state`: a Playwright `storageState` JSON.
///
/// Installs the Playwright package first if it is missing, and
/// Playwright's Chromium if no browser can be started. Progress goes to
/// `emit`. The caller registers `target_path` under `spec.secret_key`
/// (the server) or tells the person to import it (`dbs capture`).
pub fn capture_login(
    spec: &dbs_core::AuthCapture,
    target_path: &Path,
    emit: &impl Fn(String),
) -> Result<(), String> {
    capture_login_with(spec, target_path, emit, None)
}

/// [`capture_login`], optionally headless and driven through `view`.
pub(crate) fn capture_login_with(
    spec: &dbs_core::AuthCapture,
    target_path: &Path,
    emit: &impl Fn(String),
    view: Option<&RemoteView>,
) -> Result<(), String> {
    let python = capture_python().ok_or(
        "browser login needs Python 3 on the server's PATH (to run Playwright); install it \
         or import a session file instead",
    )?;
    let python = python.as_str();
    if !playwright_importable(python) {
        emit("Playwright isn't installed; installing it first.".to_string());
        run_commands(&[pip_install_playwright(python)], emit)?;
    }

    // A browser profile is written in a staged sibling and swapped in only
    // once the person saved, so cancelling or failing never alters (or
    // half-writes) the capture that backups already use.
    let staged = sibling_path(target_path, ".capturing");
    let script_out = match spec.kind.as_str() {
        "browser_session" => staged.clone(),
        "browser_cookies" | "browser_storage_state" => {
            let dir = std::env::temp_dir().join(format!(
                "dbs-capture-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            create_private_dir(&dir)
                .map_err(|e| format!("could not create {}: {e}", dir.display()))?;
            dir.join("state.json")
        }
        other => return Err(format!("unsupported capture kind: {other:?}")),
    };
    if spec.kind == "browser_session" {
        // Private before the browser writes cookies into it, and on failure too.
        std::fs::remove_dir_all(&staged).ok();
        create_private_dir(&staged)
            .map_err(|e| format!("could not create {}: {e}", staged.display()))?;
        restrict_strict(&staged, 0o700)?;
    }
    let argv = capture_argv(python, spec, &script_out, view.is_some());

    emit(format!("Opening {} on the server host.", spec.login_url));
    let ran = match run_streaming_view(&argv, emit, view) {
        Err(StepFailure::Exit(Some(NO_BROWSER_EXIT), _)) => {
            emit("No browser could be started; installing Playwright's Chromium.".to_string());
            run_commands(&[playwright_install_chromium(python)], emit)
                .and_then(|()| run_streaming_view(&argv, emit, view).map_err(StepFailure::describe))
        }
        other => other.map_err(StepFailure::describe),
    };

    if spec.kind == "browser_session" {
        let result = ran.and_then(|()| swap_in_profile(&staged, target_path));
        std::fs::remove_dir_all(&staged).ok();
        return result;
    }
    ran?;
    let result = save_captured_state(&spec.kind, &script_out, target_path);
    if let Some(dir) = script_out.parent() {
        std::fs::remove_dir_all(dir).ok();
    }
    result?;
    emit(format!("Saved to {}.", target_path.display()));
    Ok(())
}

/// `path` with `suffix` appended to its final component.
fn sibling_path(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// Replaces the profile at `target` with the staged one. The previous
/// profile is kept until the swap succeeds and put back if it fails.
fn swap_in_profile(staged: &Path, target: &Path) -> Result<(), String> {
    let previous = sibling_path(target, ".capture-old");
    std::fs::remove_dir_all(&previous).ok();
    let had_previous = std::fs::symlink_metadata(target).is_ok();
    if had_previous {
        std::fs::rename(target, &previous)
            .map_err(|e| format!("could not set aside the previous capture: {e}"))?;
    }
    if let Err(e) = std::fs::rename(staged, target) {
        if had_previous {
            std::fs::rename(&previous, target).ok();
        }
        return Err(format!("could not install the new capture: {e}"));
    }
    std::fs::remove_dir_all(&previous).ok();
    Ok(())
}

/// The argv that runs [`CAPTURE_SCRIPT`] for `spec`, writing to `out`.
fn capture_argv(
    python: &str,
    spec: &dbs_core::AuthCapture,
    out: &Path,
    remote: bool,
) -> Vec<String> {
    let mut argv = vec![
        python.to_string(),
        "-u".to_string(),
        "-c".to_string(),
        CAPTURE_SCRIPT.to_string(),
        spec.kind.clone(),
        spec.login_url.clone(),
        out.to_string_lossy().into_owned(),
        CAPTURE_TIMEOUT_SECS.to_string(),
    ];
    if remote {
        argv.push("remote".to_string());
    }
    if !spec.login_cookie.is_empty() {
        argv.push(format!("login_cookie={}", spec.login_cookie));
    }
    argv
}

/// Turns the script's storage-state JSON at `script_out` into the file
/// a `kind` capture's connector reads, written to `target_path`.
fn save_captured_state(kind: &str, script_out: &Path, target_path: &Path) -> Result<(), String> {
    let text = std::fs::read_to_string(script_out)
        .map_err(|e| format!("the capture wrote no session ({e})"))?;
    let state = validate_storage_state(&text)?;
    let cookies = state
        .get("cookies")
        .and_then(|c| c.as_array())
        .cloned()
        .unwrap_or_default();
    if cookies.is_empty() {
        return Err("the browser closed without any cookies; sign in, then close it".to_string());
    }
    let contents = match kind {
        "browser_cookies" => to_netscape_cookies(&cookies),
        _ => text,
    };
    if let Some(parent) = target_path.parent() {
        ensure_private_dir(parent)?;
    }
    write_private(target_path, contents.as_bytes())
        .map_err(|e| format!("could not write {}: {e}", target_path.display()))
}

/// Validates `dir` as a safe place for captured credentials, or creates it
/// private (0700 on unix) if it does not exist yet. Fails closed, changing
/// nothing, if it is a symlink, not a directory, or (unix) writable by group
/// or others, since someone else could then swap its entries. An existing
/// directory's permissions and contents are left as they are.
///
/// The mode check is Unix-only; on other platforms only the symlink and
/// is-a-directory checks apply and no permission guarantee is made.
pub(crate) fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "{} is a symlink; refusing to use it",
                    dir.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!("{} is not a directory", dir.display()));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o022 != 0 {
                    return Err(format!(
                        "{} is writable by other users; refusing to store credentials there",
                        dir.display()
                    ));
                }
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            create_private_dir(dir).map_err(|e| format!("could not create {}: {e}", dir.display()))
        }
        Err(e) => Err(format!("could not inspect {}: {e}", dir.display())),
    }
}

/// `chmod mode` on unix, failing if it cannot be set (a no-op elsewhere).
pub(crate) fn restrict_strict(path: &Path, mode: u32) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .map_err(|e| format!("could not secure {}: {e}", path.display()))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
        Ok(())
    }
}

/// Creates `dir` (and parents) with mode 0700 on unix, so captured
/// credentials are not listable by other local users.
pub(crate) fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(dir)
}

/// Writes `contents` to `path` as mode 0600 on unix: into a fresh
/// owner-only sibling file that is then renamed over `path`, so an
/// existing, more permissive file is replaced rather than rewritten
/// in place. Errors propagate; nothing is left behind on failure.
pub(crate) fn write_private(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let (tmp, mut file) = loop {
        let tmp = path.with_extension(format!(
            "tmp-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&tmp) {
            Ok(file) => break (tmp, file),
            // Someone else's file: leave it alone and pick another name.
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };
    // Only this call's own file is cleaned up, and only once it exists.
    let result = file
        .write_all(contents)
        .and_then(|()| file.sync_all())
        .and_then(|()| std::fs::rename(&tmp, path));
    if result.is_err() {
        std::fs::remove_file(&tmp).ok();
    }
    result
}

/// `pip install playwright` through `python`.
fn pip_install_playwright(python: &str) -> (String, Vec<String>) {
    (
        "pip install playwright".to_string(),
        [python, "-m", "pip", "install", "playwright"]
            .map(str::to_string)
            .to_vec(),
    )
}

/// `playwright install chromium` through `python`.
fn playwright_install_chromium(python: &str) -> (String, Vec<String>) {
    (
        "playwright install chromium".to_string(),
        [python, "-m", "playwright", "install", "chromium"]
            .map(str::to_string)
            .to_vec(),
    )
}

/// Why a [`run_streaming`] step failed.
#[derive(Debug)]
enum StepFailure {
    /// It could not be started.
    Launch(String),
    /// It exited unsuccessfully: the code (`None` if killed by a signal)
    /// and the last non-blank line of its stderr.
    Exit(Option<i32>, String),
}

impl StepFailure {
    fn describe(self) -> String {
        match self {
            Self::Launch(e) => format!("could not start Python: {e}"),
            Self::Exit(_, reason) if !reason.is_empty() => {
                format!("login capture failed: {reason}")
            }
            Self::Exit(code, _) => format!(
                "login capture failed (exit {})",
                code.map_or("signal".to_string(), |c| c.to_string())
            ),
        }
    }
}

/// Runs `argv`, passing each stdout line to `emit` as it is printed
/// (a login can take minutes, so the job shows progress live). Stderr
/// is collected for the failure reason.
/// Runs `argv`, streaming its stdout lines to `emit`. With a [`RemoteView`], the child's stdin becomes the
/// view's input channel and its frame lines go to the view instead of
/// `emit`. The view is detached when the child exits.
fn run_streaming_view(
    argv: &[String],
    emit: &impl Fn(String),
    view: Option<&RemoteView>,
) -> Result<(), StepFailure> {
    use std::io::{BufRead, Read};
    use std::process::Stdio;

    let [program, args @ ..] = argv else {
        return Err(StepFailure::Launch("empty argv".to_string()));
    };
    let mut child = no_console_window(&mut Command::new(program))
        .args(args)
        .stdin(if view.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| StepFailure::Launch(e.to_string()))?;
    if let (Some(view), Some(stdin)) = (view, child.stdin.take()) {
        view.attach(stdin);
    }
    let mut stderr = child.stderr.take();
    let stderr_reader = std::thread::spawn(move || {
        let mut text = String::new();
        if let Some(stderr) = stderr.as_mut() {
            stderr.read_to_string(&mut text).ok();
        }
        text
    });
    if let Some(stdout) = child.stdout.take() {
        let mut redactor = dbs_core::redact::StreamRedactor::default();
        for line in std::io::BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
        {
            if let (Some(view), Some(frame)) = (view, line.strip_prefix(FRAME_PREFIX)) {
                view.set_frame(frame);
                continue;
            }
            if let Some(text) = redactor.push(&format!("{line}\n")) {
                emit(text.trim_end_matches('\n').to_string());
            }
        }
        if let Some(text) = redactor.finish() {
            emit(text.trim_end_matches('\n').to_string());
        }
    }
    if let Some(view) = view {
        view.detach();
    }
    let status = child
        .wait()
        .map_err(|e| StepFailure::Launch(e.to_string()))?;
    let stderr_text = stderr_reader.join().unwrap_or_default();
    if status.success() {
        return Ok(());
    }
    let stderr_text = dbs_core::redact::redact(&stderr_text);
    let reason = stderr_text
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let reason = reason.to_string();
    Err(StepFailure::Exit(status.code(), reason))
}

/// What a session-style secret key points at, by naming convention:
/// `*_SESSION_DIR` is a Playwright profile directory (a zip upload),
/// `*_COOKIES_FILE` a Netscape `cookies.txt`. Anything else is a plain
/// token and `None`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionKind {
    Dir,
    Cookies,
}

impl SessionKind {
    pub fn of_key(key: &str) -> Option<Self> {
        if key.ends_with("_SESSION_DIR") {
            Some(Self::Dir)
        } else if key.ends_with("_COOKIES_FILE") {
            Some(Self::Cookies)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dir => "session",
            Self::Cookies => "cookies",
        }
    }
}

/// Health of a stored session, derived without exposing its contents.
#[derive(Debug, PartialEq, Eq)]
pub struct SessionStatus {
    /// `ok`, `unset`, `missing` (set but nothing at the path), `invalid`
    /// or `expired`.
    pub state: &'static str,
    pub detail: String,
}

impl SessionStatus {
    fn new(state: &'static str, detail: impl Into<String>) -> Self {
        Self {
            state,
            detail: detail.into(),
        }
    }
}

const MAX_STATUS_COOKIES_BYTES: u64 = 8 * 1024 * 1024;

/// Inspects the session at `value` (the secret's value, a path) for `kind`.
/// Never follows a symlink and never returns cookie content.
///
/// `login_cookie` names the cookie that proves a profile is signed in
/// (empty = unchecked); a profile without a live copy is not `ok`.
pub fn session_status(
    kind: SessionKind,
    value: Option<&str>,
    login_cookie: &str,
    now: u64,
) -> SessionStatus {
    let Some(value) = value else {
        return SessionStatus::new("unset", "nothing captured yet");
    };
    let path = Path::new(value);
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return SessionStatus::new("missing", "the saved path no longer exists");
    };
    match kind {
        SessionKind::Dir if meta.is_dir() => dir_status(path, login_cookie, now),
        SessionKind::Cookies if meta.is_file() => cookies_status(path, meta.len(), now),
        _ => SessionStatus::new("invalid", "the saved path is not the expected kind"),
    }
}

fn dir_status(dir: &Path, login_cookie: &str, now: u64) -> SessionStatus {
    match std::fs::read_dir(dir).map(|mut d| d.next().is_some()) {
        Ok(true) => {}
        Ok(false) => return SessionStatus::new("invalid", "session directory is empty"),
        Err(_) => return SessionStatus::new("invalid", "session directory is unreadable"),
    }
    if login_cookie.is_empty() {
        return SessionStatus::new("ok", "session profile present");
    }
    match browser_profile::login_cookie(dir, login_cookie, now) {
        LoginCookie::Live => SessionStatus::new("ok", "signed in: login cookie present"),
        LoginCookie::Expired => SessionStatus::new("expired", "the login cookie has expired"),
        LoginCookie::Missing => SessionStatus::new(
            "invalid",
            "not signed in: the profile has no login cookie; sign in again",
        ),
        LoginCookie::Unreadable => {
            SessionStatus::new("invalid", "the profile's cookies are unreadable")
        }
    }
}

fn cookies_status(path: &Path, len: u64, now: u64) -> SessionStatus {
    if len > MAX_STATUS_COOKIES_BYTES {
        return SessionStatus::new("invalid", "cookies file is unreasonably large");
    }
    let Ok(text) = std::fs::read_to_string(path) else {
        return SessionStatus::new("invalid", "cookies file is unreadable");
    };
    if validate_netscape_cookies(&text).is_err() {
        return SessionStatus::new("invalid", "not a Netscape cookies.txt");
    }
    // Field 5 is the expiry (0 = session cookie, which never ages out here).
    let expiries: Vec<u64> = text
        .lines()
        .map(|l| l.strip_prefix("#HttpOnly_").unwrap_or(l))
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split('\t').nth(4)?.parse().ok())
        .collect();
    let live = expiries.iter().filter(|&&e| e == 0 || e > now).count();
    match (expiries.len(), live) {
        (0, _) => SessionStatus::new("invalid", "no cookies found"),
        (n, 0) => SessionStatus::new("expired", format!("all {n} cookies have expired")),
        (n, l) => SessionStatus::new("ok", format!("{l} of {n} cookies still valid")),
    }
}

/// Raises unless `text` looks like a Netscape `cookies.txt`: the
/// conventional `# Netscape HTTP Cookie File` header, or at least one
/// well-formed tab-delimited 7-field cookie row (blank/`#` lines
/// skipped). Rejects an obviously-wrong upload before it's written
/// into place.
pub fn validate_netscape_cookies(text: &str) -> Result<(), String> {
    let has_valid_row = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .any(|l| l.split('\t').count() == 7);
    if has_valid_row || text.contains("Netscape HTTP Cookie File") {
        return Ok(());
    }
    Err("doesn't look like a Netscape cookies.txt (expected tab-delimited rows)".to_string())
}

/// Parses `text` as a Playwright `storageState` JSON (an object with
/// `cookies` and `origins` keys), or an error describing why not.
pub fn validate_storage_state(text: &str) -> Result<serde_json::Value, String> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|e| format!("not valid JSON: {e}"))?;
    let obj = value.as_object();
    let looks_right = obj.is_some_and(|o| o.contains_key("cookies") && o.contains_key("origins"));
    if !looks_right {
        return Err(
            "doesn't look like a Playwright storageState (expected 'cookies' and 'origins' \
             keys)"
                .to_string(),
        );
    }
    Ok(value)
}

/// Formats Playwright cookies (as `serde_json::Value` objects, the
/// shape a `storageState`'s `cookies` array holds) as a Netscape
/// `cookies.txt` — the format yt-dlp reads.
pub fn to_netscape_cookies(cookies: &[serde_json::Value]) -> String {
    let mut out = String::from("# Netscape HTTP Cookie File\n# Generated by rusty_dbs\n\n");
    for c in cookies {
        let domain = c.get("domain").and_then(|v| v.as_str()).unwrap_or("");
        let name = c.get("name").and_then(|v| v.as_str()).unwrap_or("");
        if domain.is_empty() || name.is_empty() {
            continue;
        }
        let include_sub = if domain.starts_with('.') {
            "TRUE"
        } else {
            "FALSE"
        };
        let path = c.get("path").and_then(|v| v.as_str()).unwrap_or("/");
        let secure = if c.get("secure").and_then(|v| v.as_bool()).unwrap_or(false) {
            "TRUE"
        } else {
            "FALSE"
        };
        let expires = c.get("expires").and_then(|v| v.as_f64()).unwrap_or(0.0);
        let expiry = if expires > 0.0 {
            (expires as i64).to_string()
        } else {
            "0".to_string()
        };
        let value = c.get("value").and_then(|v| v.as_str()).unwrap_or("");
        let http_only = c.get("httpOnly").and_then(|v| v.as_bool()).unwrap_or(false);
        let domain_field = if http_only {
            format!("#HttpOnly_{domain}")
        } else {
            domain.to_string()
        };
        out.push_str(
            &[
                domain_field.as_str(),
                include_sub,
                path,
                secure,
                &expiry,
                name,
                value,
            ]
            .join("\t"),
        );
        out.push('\n');
    }
    out
}

/// Zips the directory `dir` (a captured browser profile) into `out`, the
/// format [`extract_session_zip`] and the server's Import take. Entry
/// names are relative to `dir`, with `/` separators.
pub fn zip_dir(dir: &Path, out: &Path) -> Result<(), String> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600); // the zip holds a logged-in browser profile
    }
    let file = opts
        .open(out)
        .map_err(|e| format!("could not create {}: {e}", out.display()))?;
    restrict_strict(out, 0o600)?; // before any profile data is written
    let mut zip = zip::ZipWriter::new(file);
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        let entries = std::fs::read_dir(&current)
            .map_err(|e| format!("could not read {}: {e}", current.display()))?;
        for entry in entries {
            let path = entry
                .map_err(|e| format!("could not read {}: {e}", current.display()))?
                .path();
            let name = path
                .strip_prefix(dir)
                .map_err(|e| e.to_string())?
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            if path.is_dir() {
                zip.add_directory(name, options)
                    .map_err(|e| format!("could not add {}: {e}", path.display()))?;
                pending.push(path);
                continue;
            }
            let data = std::fs::read(&path)
                .map_err(|e| format!("could not read {}: {e}", path.display()))?;
            zip.start_file(name, options)
                .map_err(|e| format!("could not add {}: {e}", path.display()))?;
            std::io::Write::write_all(&mut zip, &data)
                .map_err(|e| format!("could not write {}: {e}", out.display()))?;
        }
    }
    zip.finish()
        .map_err(|e| format!("could not finish {}: {e}", out.display()))?;
    Ok(())
}

/// Extracts a zipped Playwright profile directory into `target_dir`,
/// guarding against zip-slip: every entry must resolve to a path
/// *inside* `target_dir`, or the whole upload is rejected before
/// anything is written.
pub fn extract_session_zip(data: &[u8], target_dir: &Path) -> Result<(), String> {
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(data))
        .map_err(|e| format!("not a valid zip file: {e}"))?;

    // Validate everything before the first mutation. The only side effect
    // allowed here is creating a missing destination, which is removed again
    // (it is still empty) if validation fails.
    let created = std::fs::symlink_metadata(target_dir).is_err();
    let validated = validate_import(&mut archive, target_dir);
    if validated.is_err() && created {
        std::fs::remove_dir(target_dir).ok();
    }
    validated?;

    restrict_strict(target_dir, 0o700)?;
    // Playwright profiles hold no symlinks: drop them rather than trust
    // their targets.
    let options = zip::read::ExtractOptions::default()
        .symlink_action(zip::read::SymlinkExtractAction::NoExtract);
    archive
        .extract_with_options(target_dir, options)
        .map_err(|e| format!("failed to extract zip: {e}"))?;
    // Whatever modes the archive carried, the profile is owner-only.
    tighten_tree(target_dir)
}

/// Read-only checks run before an import touches anything: the destination
/// is a private-safe directory, holds no multiply linked files, and no entry
/// escapes it or passes through a symlink.
fn validate_import(
    archive: &mut zip::ZipArchive<std::io::Cursor<&[u8]>>,
    target_dir: &Path,
) -> Result<(), String> {
    ensure_private_dir(target_dir)?;
    reject_shared_files(target_dir)?;
    let base = target_dir
        .canonicalize()
        .map_err(|e| format!("could not resolve {}: {e}", target_dir.display()))?;

    for i in 0..archive.len() {
        let entry_name = archive
            .by_index(i)
            .map_err(|e| format!("could not read zip entry {i}: {e}"))?
            .name()
            .map_err(|e| format!("invalid zip entry name at {i}: {e}"))?
            .into_owned();
        let joined = target_dir.join(&entry_name);
        // The entry needn't exist yet to check containment: walk its
        // components against `base` directly instead of canonicalizing
        // (which requires the path to already exist).
        let mut resolved = base.clone();
        for component in joined
            .strip_prefix(target_dir)
            .unwrap_or(&joined)
            .components()
        {
            match component {
                std::path::Component::ParentDir => {
                    if !resolved.pop() {
                        return Err(format!(
                            "zip entry escapes target directory: {entry_name:?}"
                        ));
                    }
                }
                std::path::Component::Normal(part) => {
                    resolved.push(part);
                    // A link already on disk would redirect the write elsewhere.
                    if std::fs::symlink_metadata(&resolved)
                        .is_ok_and(|m| m.file_type().is_symlink())
                    {
                        return Err(format!(
                            "zip entry passes through a symlink: {entry_name:?}"
                        ));
                    }
                }
                _ => {}
            }
        }
        if resolved != base && !resolved.starts_with(&base) {
            return Err(format!(
                "zip entry escapes target directory: {entry_name:?}"
            ));
        }
    }
    Ok(())
}

/// Sets every directory under `dir` to 0700 and every file to 0600 (unix).
/// Symlinks already on disk are neither followed nor changed, so the walk
/// can never touch anything outside `dir`. Files with several hard links are
/// refused up front (before any change): chmod would alter the shared inode,
/// which may also be reachable from outside `dir`.
fn tighten_tree(dir: &Path) -> Result<(), String> {
    reject_shared_files(dir)?;
    apply_tighten(dir)
}

#[cfg(unix)]
fn reject_shared_files(dir: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let read_err = |e: std::io::Error| format!("could not read {}: {e}", dir.display());
    for entry in std::fs::read_dir(dir).map_err(read_err)? {
        let entry = entry.map_err(read_err)?;
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path).map_err(read_err)?;
        if meta.is_dir() {
            reject_shared_files(&path)?;
        } else if meta.is_file() && meta.nlink() > 1 {
            return Err(format!(
                "{} has multiple hard links; refusing to change its permissions",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn reject_shared_files(_dir: &Path) -> Result<(), String> {
    Ok(())
}

fn apply_tighten(dir: &Path) -> Result<(), String> {
    let read_err = |e: std::io::Error| format!("could not read {}: {e}", dir.display());
    for entry in std::fs::read_dir(dir).map_err(read_err)? {
        let entry = entry.map_err(read_err)?;
        let kind = entry.file_type().map_err(read_err)?;
        let path = entry.path();
        if kind.is_symlink() {
            continue;
        }
        if kind.is_dir() {
            restrict_strict(&path, 0o700)?;
            apply_tighten(&path)?;
        } else {
            restrict_strict(&path, 0o600)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dbs-web-setup-test-{label}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    fn write_script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "#!/bin/sh").unwrap();
        writeln!(f, "{body}").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    }

    // `write_script` writes a `#!/bin/sh` script and relies on the OS
    // (not `run_commands`) to honor the shebang and the executable bit
    // set below — a kernel `exec()` feature Windows doesn't have (a
    // `.sh` file there just fails to launch: "%1 is not a valid Win32
    // application"). `run_commands` itself is fully cross-platform (it
    // always execs the given argv directly, e.g. real `python`/`pip` in
    // production); only this test's own script-writing fixture is
    // Unix-only, matching the same constraint on the connector-fixture
    // tests in `lib.rs`.
    #[cfg(unix)]
    #[test]
    fn run_commands_streams_output_and_reports_ok_on_success() {
        let dir = temp_dir("run-ok");
        let script = write_script(&dir, "ok.sh", "echo hello\necho world");
        let mut lines = Vec::new();
        let result = run_commands(
            &[(
                "say hi".to_string(),
                vec![script.to_string_lossy().to_string()],
            )],
            |line| lines.push(line),
        );
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            lines,
            vec!["$ say hi", "hello", "world", "[ok] say hi", "Done."]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn run_commands_stops_at_the_first_failing_step_with_a_clear_error() {
        let dir = temp_dir("run-fail");
        let bad = write_script(&dir, "bad.sh", "echo trying\nexit 7");
        let never = write_script(&dir, "never.sh", "echo should-not-run");
        let mut lines = Vec::new();
        let result = run_commands(
            &[
                (
                    "bad step".to_string(),
                    vec![bad.to_string_lossy().to_string()],
                ),
                (
                    "never step".to_string(),
                    vec![never.to_string_lossy().to_string()],
                ),
            ],
            |line| lines.push(line),
        );
        let err = result.unwrap_err();
        assert!(err.contains("bad step") && err.contains("exit 7"), "{err}");
        assert!(lines.contains(&"trying".to_string()));
        assert!(!lines.iter().any(|l| l.contains("should-not-run")));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn run_commands_reports_a_command_that_fails_to_launch() {
        let result = run_commands(
            &[(
                "nonexistent".to_string(),
                vec!["/no/such/binary-xyz".to_string()],
            )],
            |_| {},
        );
        let err = result.unwrap_err();
        assert!(
            err.contains("nonexistent") && err.contains("failed to launch"),
            "{err}"
        );
    }

    #[test]
    fn install_commands_is_empty_when_the_connector_declares_nothing() {
        let rc = fake_rc(&[], false);
        assert_eq!(install_commands(&rc), Some(Vec::new()));
    }

    #[test]
    fn install_commands_derives_pip_and_playwright_steps() {
        let rc = fake_rc(&["foo".to_string(), "bar".to_string()], true);
        let steps = install_commands(&rc).unwrap();
        assert_eq!(steps.len(), 2);
        assert!(steps[0].0.contains("pip install foo bar"));
        assert!(steps[1].0.contains("playwright install chromium"));
    }

    fn fake_rc(pip_requirements: &[String], needs_playwright_browser: bool) -> RegisteredConnector {
        use dbs_core::{Capabilities, Handshake};
        RegisteredConnector {
            type_: "fake".to_string(),
            plugin_id: "fake:fake".to_string(),
            dist_name: "fake".to_string(),
            is_builtin: true,
            command: std::path::PathBuf::from("/bin/true"),
            args: Vec::new(),
            handshake: Handshake {
                type_: "fake".to_string(),
                core_api_version: 1,
                schema_version: 1,
                capabilities: Capabilities::default(),
                secret_keys: vec![],
                item_kinds: vec!["note".to_string()],
                display_name: None,
                description: None,
                export_profile: None,
                auth_capture: None,
                volatile_fields: Vec::new(),
                pip_requirements: pip_requirements.to_vec(),
                needs_playwright_browser,
                config_schema: serde_json::Value::Null,
            },
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_install_job_emits_lines_and_succeeds_through_a_real_job() {
        let dir = temp_dir("install-job");
        let script = write_script(&dir, "ok.sh", "echo installed");
        let manager = crate::jobs::JobManager::new();
        let commands = vec![(
            "install".to_string(),
            vec![script.to_string_lossy().to_string()],
        )];
        let job = manager
            .start(json!({"kind": "install"}), move |job| {
                run_install_job(&job, &commands)
            })
            .ok()
            .unwrap();
        for _ in 0..200 {
            if job.status() != crate::jobs::JobStatus::Running {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(job.status(), crate::jobs::JobStatus::Done);
        let snap = job.snapshot();
        assert!(
            snap.events.contains(&json!({"line": "installed"})),
            "{:?}",
            snap.events
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    fn write_state(dir: &Path, state: &serde_json::Value) -> std::path::PathBuf {
        let path = dir.join("state.json");
        std::fs::write(&path, state.to_string()).unwrap();
        path
    }

    #[test]
    fn a_failed_private_write_leaves_other_files_and_its_own_temp_behind_no_trace() {
        let dir = std::env::temp_dir().join(format!("dbs-wp-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bystander = dir.join(format!("c.tmp-{}-0", std::process::id()));
        std::fs::write(&bystander, "keep me").unwrap();
        let target = dir.join("c");
        std::fs::create_dir(&target).unwrap(); // rename onto a directory fails
        assert!(write_private(&target, b"secret").is_err());
        assert_eq!(std::fs::read_to_string(&bystander).unwrap(), "keep me");
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}"); // bystander + target dir only
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_saved_capture_is_private_to_the_owner() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("dbs-perm-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script_out = dir.join("out.json");
        std::fs::write(
            &script_out,
            r#"{"cookies":[{"name":"s","value":"v","domain":".x.com","path":"/","expires":-1,"secure":true}],"origins":[]}"#,
        )
        .unwrap();
        let target = dir.join("captures").join("c.json");
        save_captured_state("browser_storage_state", &script_out, &target).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&target), 0o600);
        assert_eq!(mode(target.parent().unwrap()), 0o700);
        // replacing a world-readable file yields an owner-only one
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
        save_captured_state("browser_storage_state", &script_out, &target).unwrap();
        assert_eq!(mode(&target), 0o600);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_cookies_capture_is_saved_as_netscape_cookies() {
        let dir = temp_dir("save-cookies");
        let state = json!({"cookies": [{"domain": ".youtube.com", "name": "SID",
            "value": "v", "path": "/", "secure": true, "expires": 2000000000.0}],
            "origins": []});
        let script_out = write_state(&dir, &state);
        let target = dir.join("captures").join("yt-cookies.txt");
        save_captured_state("browser_cookies", &script_out, &target).unwrap();
        let text = std::fs::read_to_string(&target).unwrap();
        assert!(text.starts_with("# Netscape HTTP Cookie File"), "{text}");
        assert!(text.contains(".youtube.com\tTRUE\t/\tTRUE\t2000000000\tSID\tv"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_storage_state_capture_is_saved_as_is() {
        let dir = temp_dir("save-state");
        let state = json!({"cookies": [{"domain": "a.com", "name": "n", "value": "v"}],
            "origins": []});
        let script_out = write_state(&dir, &state);
        let target = dir.join("out.json");
        save_captured_state("browser_storage_state", &script_out, &target).unwrap();
        let saved: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&target).unwrap()).unwrap();
        assert_eq!(saved, state);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_capture_without_cookies_is_an_error_and_writes_nothing() {
        let dir = temp_dir("save-empty");
        let script_out = write_state(&dir, &json!({"cookies": [], "origins": []}));
        let target = dir.join("cookies.txt");
        let err = save_captured_state("browser_cookies", &script_out, &target).unwrap_err();
        assert!(err.contains("without any cookies"), "{err}");
        assert!(!target.exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_capture_that_wrote_nothing_is_an_error() {
        let dir = temp_dir("save-missing");
        let err = save_captured_state(
            "browser_cookies",
            &dir.join("nope.json"),
            &dir.join("c.txt"),
        )
        .unwrap_err();
        assert!(err.contains("wrote no session"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_zipped_profile_extracts_back_to_the_same_files() {
        let dir = temp_dir("zip-roundtrip");
        let profile = dir.join("profile");
        std::fs::create_dir_all(profile.join("Default").join("Network")).unwrap();
        std::fs::write(profile.join("Local State"), "{}").unwrap();
        std::fs::write(profile.join("Default").join("Network").join("Cookies"), "c").unwrap();
        let zip_path = dir.join("session.zip");
        zip_dir(&profile, &zip_path).unwrap();

        let out = dir.join("extracted");
        extract_session_zip(&std::fs::read(&zip_path).unwrap(), &out).unwrap();
        assert_eq!(
            std::fs::read_to_string(out.join("Local State")).unwrap(),
            "{}"
        );
        assert_eq!(
            std::fs::read_to_string(out.join("Default").join("Network").join("Cookies")).unwrap(),
            "c"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_failed_capture_reports_the_scripts_last_stderr_line() {
        let failure = StepFailure::Exit(Some(1), "the browser closed".to_string());
        assert_eq!(
            failure.describe(),
            "login capture failed: the browser closed"
        );
        assert_eq!(
            StepFailure::Exit(Some(2), String::new()).describe(),
            "login capture failed (exit 2)"
        );
    }

    #[test]
    fn the_capture_script_is_passed_the_spec_and_output_path() {
        let spec = dbs_core::AuthCapture {
            kind: "browser_cookies".to_string(),
            secret_key: "K".to_string(),
            login_url: "https://example.com/login".to_string(),
            label: String::new(),
            target_dir_option: String::new(),
            target_path: String::new(),
            per_source: true,
            login_cookie: String::new(),
        };
        let argv = capture_argv("py", &spec, Path::new("out.json"), false);
        assert_eq!(argv[..3], ["py", "-u", "-c"]);
        assert!(argv[3].contains("launch_persistent_context"));
        assert_eq!(
            argv[4..],
            [
                "browser_cookies",
                "https://example.com/login",
                "out.json",
                &CAPTURE_TIMEOUT_SECS.to_string()
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_streaming_passes_stdout_lines_and_reports_the_exit() {
        let dir = temp_dir("streaming");
        let ok = write_script(&dir, "ok.sh", "echo one\necho two");
        let lines = std::sync::Mutex::new(Vec::new());
        run_streaming_view(
            &[ok.to_string_lossy().into_owned()],
            &|l| lines.lock().unwrap().push(l),
            None,
        )
        .unwrap();
        assert_eq!(*lines.lock().unwrap(), ["one", "two"]);

        let bad = write_script(&dir, "bad.sh", "echo why >&2\nexit 3");
        let err =
            run_streaming_view(&[bad.to_string_lossy().into_owned()], &|_| {}, None).unwrap_err();
        assert!(
            matches!(&err, StepFailure::Exit(Some(3), r) if r == "why"),
            "{err:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn run_streaming_view_routes_frames_to_the_view_and_input_to_stdin() {
        use crate::remote_view::Input;
        let dir = temp_dir("view");
        // Prints a frame, echoes the first stdin line, then exits.
        let script = write_script(
            &dir,
            "view.sh",
            "printf '\\001F QUJD\\n'\nread line\necho \"got $line\"",
        );
        let view = std::sync::Arc::new(RemoteView::default());
        let lines = std::sync::Mutex::new(Vec::new());
        let sender = {
            let view = view.clone();
            std::thread::spawn(move || {
                while view.send_all(&[Input::Done]).is_err() {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            })
        };
        run_streaming_view(
            &[script.to_string_lossy().into_owned()],
            &|l| lines.lock().unwrap().push(l),
            Some(&view),
        )
        .unwrap();
        sender.join().unwrap();
        assert_eq!(*lines.lock().unwrap(), [r#"got {"t":"done"}"#]);
        assert!(!view.is_active(), "detached on exit");
        assert_eq!(view.frame_after(0), None, "frame dropped on exit");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_step_never_echoes_its_stderr_into_the_error() {
        let dir = temp_dir("run-stderr");
        let noisy = write_script(
            &dir,
            "noisy.sh",
            "echo 'token=hunter2-not-a-known-format' >&2\nexit 2",
        );
        let err = run_commands(
            &[("noisy".into(), vec![noisy.to_string_lossy().into_owned()])],
            |_| {},
        )
        .unwrap_err();
        assert!(err.contains("exit 2") && !err.contains("hunter2"), "{err}");
        assert!(!err.contains("no pip"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_missing_pip_adds_only_the_fixed_how_to_fix_it_hint() {
        let dir = temp_dir("run-nopip");
        let nopip = write_script(
            &dir,
            "nopip.sh",
            "echo '/usr/bin/python3: No module named pip' >&2\nexit 1",
        );
        let err = run_commands(
            &[("pip".into(), vec![nopip.to_string_lossy().into_owned()])],
            |_| {},
        )
        .unwrap_err();
        assert!(
            err.contains("python3 -m venv") && err.contains(CAPTURE_PYTHON_ENV),
            "{err}"
        );
        assert!(
            !err.contains("/usr/bin/python3"),
            "stderr text is not echoed: {err}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn swap_in_profile_replaces_the_previous_capture() {
        let dir = temp_dir("swap");
        let (target, staged) = (dir.join("p"), dir.join("p.capturing"));
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(target.join("old"), "1").unwrap();
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::write(staged.join("new"), "2").unwrap();
        swap_in_profile(&staged, &target).unwrap();
        assert!(target.join("new").exists() && !target.join("old").exists());
        assert!(!staged.exists() && !dir.join("p.capture-old").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn swap_in_profile_restores_the_previous_capture_when_the_swap_fails() {
        let dir = temp_dir("swap-fail");
        let target = dir.join("p");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(target.join("old"), "1").unwrap();
        // The staged profile is missing, so the second rename fails.
        assert!(swap_in_profile(&dir.join("missing"), &target).is_err());
        assert!(target.join("old").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn validate_netscape_cookies_accepts_the_conventional_header() {
        assert!(validate_netscape_cookies("# Netscape HTTP Cookie File\n").is_ok());
    }

    #[test]
    fn validate_netscape_cookies_accepts_a_seven_field_row() {
        let row = ".example.com\tTRUE\t/\tFALSE\t0\tname\tvalue";
        assert!(validate_netscape_cookies(row).is_ok());
    }

    #[test]
    fn validate_netscape_cookies_rejects_garbage() {
        assert!(validate_netscape_cookies("not cookies at all").is_err());
    }

    #[test]
    fn validate_storage_state_accepts_cookies_and_origins() {
        let text = r#"{"cookies": [], "origins": []}"#;
        assert!(validate_storage_state(text).is_ok());
    }

    #[test]
    fn validate_storage_state_rejects_invalid_json() {
        let err = validate_storage_state("not json").unwrap_err();
        assert!(err.contains("not valid JSON"), "{err}");
    }

    #[test]
    fn validate_storage_state_rejects_json_missing_the_expected_keys() {
        let err = validate_storage_state("{}").unwrap_err();
        assert!(err.contains("storageState"), "{err}");
    }

    #[test]
    fn to_netscape_cookies_formats_a_cookie_as_a_tab_delimited_row() {
        let cookies = vec![json!({
            "domain": ".example.com",
            "name": "sid",
            "value": "abc123",
            "path": "/",
            "secure": true,
            "httpOnly": true,
            "expires": 1700000000,
        })];
        let text = to_netscape_cookies(&cookies);
        assert!(
            text.contains("#HttpOnly_.example.com\tTRUE\t/\tTRUE\t1700000000\tsid\tabc123"),
            "{text}"
        );
    }

    #[test]
    fn to_netscape_cookies_skips_a_cookie_with_no_domain_or_name() {
        let cookies = vec![json!({"name": "sid", "value": "x"})];
        let text = to_netscape_cookies(&cookies);
        assert_eq!(
            text,
            "# Netscape HTTP Cookie File\n# Generated by rusty_dbs\n\n"
        );
    }

    fn write_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            let options: zip::write::FileOptions<()> = zip::write::FileOptions::default();
            for (name, content) in entries {
                writer.start_file(*name, options).unwrap();
                writer.write_all(content).unwrap();
            }
            writer.finish().unwrap();
        }
        buf.into_inner()
    }

    #[cfg(unix)]
    #[test]
    fn import_fails_closed_on_an_unsafe_destination_and_changes_nothing() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = std::env::temp_dir().join(format!("dbs-dest-test-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut zip = zip::ZipWriter::new(&mut buf);
            let opts = zip::write::SimpleFileOptions::default();
            zip.add_directory("Default", opts).unwrap();
            zip.start_file("Default/Cookies", opts).unwrap();
            zip.write_all(b"dummy").unwrap();
            zip.finish().unwrap();
        }
        let data = buf.into_inner();

        // 1. destination is a symlink to an unrelated directory
        let outside = dir.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = dir.join("link");
        symlink(&outside, &link).unwrap();
        assert!(extract_session_zip(&data, &link).is_err());
        assert_eq!(mode(&outside), 0o755);
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);

        // 2. destination is writable by others: refused, mode untouched
        let open = dir.join("open");
        std::fs::create_dir_all(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(extract_session_zip(&data, &open).is_err());
        assert_eq!(mode(&open), 0o777);

        // 3. destination holds a link that would redirect an entry
        let session = dir.join("session");
        std::fs::create_dir_all(&session).unwrap();
        symlink(&outside, session.join("Default")).unwrap();
        assert!(extract_session_zip(&data, &session).is_err());
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);

        // 4. a capture file's parent that is a symlink or world-writable
        let target = link.join("c.json");
        assert!(ensure_private_dir(target.parent().unwrap()).is_err());
        assert!(ensure_private_dir(&open).is_err());
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);

        // normal import into a fresh and into an existing 0755 destination
        let fresh = dir.join("fresh");
        extract_session_zip(&data, &fresh).unwrap();
        assert_eq!(mode(&fresh), 0o700);
        let existing = dir.join("existing");
        std::fs::create_dir_all(&existing).unwrap();
        extract_session_zip(&data, &existing).unwrap();
        assert_eq!(mode(&existing.join("Default").join("Cookies")), 0o600);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn tightening_never_follows_symlinks_out_of_the_session_dir() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = std::env::temp_dir().join(format!("dbs-symlink-perm-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let outside = dir.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let outside_file = outside.join("keep.txt");
        std::fs::write(&outside_file, "x").unwrap();
        std::fs::set_permissions(&outside_file, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o755)).unwrap();
        let session = dir.join("session");
        std::fs::create_dir_all(&session).unwrap();
        symlink(&outside_file, session.join("file-link")).unwrap();
        symlink(&outside, session.join("dir-link")).unwrap();
        tighten_tree(&session).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&outside_file), 0o644);
        assert_eq!(mode(&outside), 0o755);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn hard_linked_files_are_refused_before_any_permission_change() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("hardlink");
        let outside = dir.join("outside.txt");
        std::fs::write(&outside, "x").unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o644)).unwrap();
        let session = dir.join("session");
        std::fs::create_dir_all(&session).unwrap();
        let other = session.join("other.txt");
        std::fs::write(&other, "y").unwrap();
        std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::hard_link(&outside, session.join("linked")).unwrap();
        let err = tighten_tree(&session).unwrap_err();
        assert!(err.contains("hard links"), "{err}");
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&outside), 0o644);
        assert_eq!(mode(&other), 0o644);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn import_rejects_a_hard_linked_destination_before_extracting_anything() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = temp_dir("import-hardlink");
        let outside = dir.join("outside.txt");
        std::fs::write(&outside, "keep").unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o644)).unwrap();
        let target = dir.join("profile");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o750)).unwrap();
        std::fs::hard_link(&outside, target.join("Cookies")).unwrap();
        let data = write_zip(&[("Cookies", b"replaced"), ("new.txt", b"n")]);
        let before = std::fs::metadata(&outside).unwrap();
        let err = extract_session_zip(&data, &target).unwrap_err();
        assert!(err.contains("hard links"), "{err}");
        let after = std::fs::metadata(&outside).unwrap();
        assert_eq!(std::fs::read(&outside).unwrap(), b"keep");
        assert_eq!(std::fs::read(target.join("Cookies")).unwrap(), b"keep");
        assert_eq!(after.permissions().mode(), before.permissions().mode());
        assert_eq!(after.mtime(), before.mtime());
        assert!(!target.join("new.txt").exists());
        let root = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(root, 0o750, "destination root must be untouched");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_rejected_import_leaves_no_new_destination_behind() {
        let dir = temp_dir("import-reject-fresh");
        let target = dir.join("profile");
        let data = write_zip(&[("../escape", b"x")]);
        assert!(extract_session_zip(&data, &target).is_err());
        assert!(!target.exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn an_extracted_session_is_owner_only_whatever_the_archive_says() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("dbs-zip-perm-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let target = dir.join("profile");
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut zip = zip::ZipWriter::new(&mut buf);
            let loose = zip::write::SimpleFileOptions::default().unix_permissions(0o777);
            zip.add_directory("Default", loose).unwrap();
            zip.start_file("Default/Cookies", loose).unwrap();
            zip.write_all(b"dummy").unwrap();
            zip.finish().unwrap();
        }
        extract_session_zip(&buf.into_inner(), &target).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&target), 0o700);
        assert_eq!(mode(&target.join("Default")), 0o700);
        assert_eq!(mode(&target.join("Default").join("Cookies")), 0o600);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn extract_session_zip_writes_every_entry_under_the_target_dir() {
        let dir = temp_dir("extract-ok");
        let target = dir.join("profile");
        let data = write_zip(&[("Cookies", b"data"), ("sub/dir/file.txt", b"nested")]);
        extract_session_zip(&data, &target).unwrap();
        assert_eq!(std::fs::read(target.join("Cookies")).unwrap(), b"data");
        assert_eq!(
            std::fs::read(target.join("sub/dir/file.txt")).unwrap(),
            b"nested"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn extract_session_zip_rejects_a_zip_slip_entry() {
        let dir = temp_dir("extract-slip");
        let target = dir.join("profile");
        let data = write_zip(&[("../../etc/passwd", b"pwned")]);
        let err = extract_session_zip(&data, &target).unwrap_err();
        assert!(err.contains("escapes target directory"), "{err}");
        assert!(!dir.join("../etc/passwd").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn extract_session_zip_never_creates_symlinks_or_setuid_files() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("extract-malicious");
        let target = dir.join("profile");
        let outside = dir.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut w = zip::ZipWriter::new(&mut buf);
            let o: zip::write::FileOptions<()> = zip::write::FileOptions::default();
            // Symlink escaping the target, then a file written "through" it.
            w.add_symlink("link", outside.to_str().unwrap(), o).unwrap();
            w.start_file("link/pwned", o).unwrap();
            w.write_all(b"x").unwrap();
            // SUID + executable file.
            w.start_file("suid", o.unix_permissions(0o4755)).unwrap();
            w.write_all(b"x").unwrap();
            w.finish().unwrap();
        }
        // Either outcome is safe; what matters is nothing escapes.
        let _ = extract_session_zip(&buf.into_inner(), &target);
        assert!(!outside.join("pwned").exists(), "wrote through symlink");
        let link = target.join("link");
        let is_link = std::fs::symlink_metadata(&link)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false);
        assert!(!is_link, "symlink was created");
        if let Ok(m) = std::fs::metadata(target.join("suid")) {
            assert_eq!(m.permissions().mode() & 0o7000, 0, "special bits kept");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn extract_session_zip_rejects_a_non_zip_payload() {
        let dir = temp_dir("extract-bad");
        let target = dir.join("profile");
        let err = extract_session_zip(b"not a zip", &target).unwrap_err();
        assert!(err.contains("not a valid zip file"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn session_kind_follows_the_key_naming_convention() {
        assert_eq!(
            SessionKind::of_key("REDDIT_SESSION_DIR"),
            Some(SessionKind::Dir)
        );
        assert_eq!(
            SessionKind::of_key("UDEMY_COOKIES_FILE"),
            Some(SessionKind::Cookies)
        );
        assert_eq!(SessionKind::of_key("RAINDROP_TOKEN"), None);
    }

    #[test]
    fn session_status_classifies_cookie_files_without_reading_them_out() {
        let dir = temp_dir("session-status");
        let write = |name: &str, body: &str| {
            let p = dir.join(name);
            std::fs::write(&p, body).unwrap();
            p.to_string_lossy().into_owned()
        };
        let st = |v: Option<&str>| session_status(SessionKind::Cookies, v, "", 1_000);
        assert_eq!(st(None).state, "unset");
        assert_eq!(st(Some("/definitely/not/here")).state, "missing");
        assert_eq!(st(Some(&write("junk", "hello"))).state, "invalid");
        let live = write(
            "live",
            "# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t0\tn\tv\n",
        );
        assert_eq!(st(Some(&live)).state, "ok");
        let old = write(
            "old",
            "# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t500\tn\tv\n",
        );
        assert_eq!(st(Some(&old)).state, "expired");
        let mixed = write("mixed", "# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t500\tn\tv\n.a.com\tTRUE\t/\tFALSE\t9999\tm\tv\n");
        assert_eq!(st(Some(&mixed)).detail, "1 of 2 cookies still valid");
    }

    #[test]
    fn a_profile_without_its_login_cookie_is_never_ok() {
        let dir = temp_dir("session-status-login");
        std::fs::write(dir.join("Local State"), "{}").unwrap();
        let d = dir.to_string_lossy().into_owned();
        let st = |cookie: &str| session_status(SessionKind::Dir, Some(&d), cookie, 0);
        // No cookie store at all: a blocked sign-in leaves exactly this.
        let logged_out = st("reddit_session");
        assert_eq!(logged_out.state, "invalid");
        assert!(logged_out.detail.contains("not signed in"));
        // A corrupt store is reported, not trusted.
        let net = dir.join("Default/Network");
        std::fs::create_dir_all(&net).unwrap();
        std::fs::write(net.join("Cookies"), "garbage, not sqlite").unwrap();
        assert_eq!(st("reddit_session").state, "invalid");
        // A source that names no login cookie keeps the presence check.
        assert_eq!(st("").state, "ok");
    }

    #[test]
    fn the_capture_argv_names_the_login_cookie_only_when_set() {
        let mut spec = dbs_core::AuthCapture {
            kind: "browser_session".to_string(),
            ..Default::default()
        };
        let argv = |spec: &dbs_core::AuthCapture| capture_argv("py", spec, Path::new("o"), true);
        assert_eq!(argv(&spec).last().map(String::as_str), Some("remote"));
        spec.login_cookie = "reddit_session".to_string();
        assert_eq!(argv(&spec)[8..], ["remote", "login_cookie=reddit_session"]);
    }

    #[test]
    fn the_capture_script_refuses_a_session_without_a_live_login_cookie() {
        let probe = "import runpy,sys,time; f=runpy.run_path(sys.argv[1])['signed_in']; \
                     n=time.time(); \
                     print(f([{'name':'loid','expires':n+99}],'rs'), \
                           f([{'name':'rs','expires':n-5}],'rs'), \
                           f([{'name':'rs','expires':n+99}],'rs'), \
                           f([{'name':'rs','expires':-1}],'rs'), \
                           f([],''))";
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/capture_login.py");
        let Ok(out) = Command::new("python3")
            .args(["-I", "-c", probe, script])
            .output()
        else {
            return; // no Python here; the CI image has it
        };
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "False False True True True"
        );
    }

    #[test]
    fn persisting_returns_what_the_reopened_profile_kept() {
        // A fake Playwright whose reopened profile keeps only a non-login cookie.
        let probe = r#"
import runpy, sys
ns = runpy.run_path(sys.argv[1])
class C:
    def clear_cookies(s): pass
    def add_cookies(s, c): pass
    def close(s): pass
    def cookies(s): return [{'name': 'loid', 'expires': 9e12}]
class B:
    def launch_persistent_context(s, **k): return C()
class P: chromium = B()
kept = ns['persist_cookies'](P(), ns['Path']('/x'), [{'name': 'rs', 'expires': 1}])
print(ns['signed_in'](kept, 'rs'), ns['signed_in'](kept, ''), len(kept))
"#;
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/capture_login.py");
        let Ok(out) = Command::new("python3")
            .args(["-I", "-c", probe, script])
            .output()
        else {
            return; // no Python here
        };
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "False True 1");
    }

    #[test]
    fn session_status_rejects_the_wrong_kind_of_path_and_empty_profiles() {
        let dir = temp_dir("session-status-dir");
        let d = dir.to_string_lossy().into_owned();
        assert_eq!(
            session_status(SessionKind::Dir, Some(&d), "", 0).state,
            "invalid"
        );
        std::fs::write(dir.join("f"), "x").unwrap();
        assert_eq!(
            session_status(SessionKind::Dir, Some(&d), "", 0).state,
            "ok"
        );
        assert_eq!(
            session_status(SessionKind::Cookies, Some(&d), "", 0).state,
            "invalid"
        );
    }
}
