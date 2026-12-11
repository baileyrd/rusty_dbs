//! `/api` setup handlers.

use super::*;

/// `dbs serve --no-setup` disables every mutating setup/capture/import
/// route server-side, not just their buttons in the UI (`allow_setup`'s
/// own doc-comment in `lib.rs` names this issue as the one that wires
/// the gate up) — a `--no-setup` server refuses to run installers or
/// write capture files even if a client calls these routes directly.
pub(super) fn require_setup_enabled(state: &AppState) -> Result<(), ApiError> {
    if state.allow_setup {
        Ok(())
    } else {
        Err(ApiError(
            StatusCode::FORBIDDEN,
            "setup routes are disabled (dbs serve --no-setup)".to_string(),
        ))
    }
}

pub(super) fn job_already_running_error() -> ApiError {
    ApiError(StatusCode::CONFLICT, "a job is already running".to_string())
}

/// `POST /api/connectors/:type/install` — starts `dbs-web::setup`'s
/// dependency-install job (`installConnector`, `app.js`) as a background
/// [`crate::jobs::Job`]; progress streams over the shared
/// `GET /api/setup/:id/stream` mount (`crate::jobs::sse_router`, mounted
/// in `lib.rs` on the same [`crate::jobs::JobManager`] `/api/backup`
/// uses — one at-most-one-job-at-a-time primitive for the whole app,
/// same as the reference's single `SetupManager`).
pub(super) async fn install_connector(
    State(state): State<AppState>,
    Path(type_): Path<String>,
) -> Result<Json<JobSnapshot>, ApiError> {
    require_setup_enabled(&state)?;
    let config = state.config.current();
    let type_for_job = type_.clone();
    let result = state
        .job_manager
        .start(json!({"kind": "install", "type": type_}), move |job| {
            let (registry, _report) = build_registry(&config);
            let rc = registry
                .get(&type_for_job)
                .ok_or_else(|| format!("no such connector: {type_for_job:?}"))?;
            let commands = crate::setup::install_commands(rc)
                .ok_or_else(|| "no Python interpreter found on PATH to install with".to_string())?;
            crate::setup::run_install_job(&job, &commands)
        });
    match result {
        Ok(job) => Ok(Json(job.snapshot())),
        Err(JobAlreadyRunning) => Err(job_already_running_error()),
    }
}

/// Shared body for `POST /api/connectors/:type/capture` and
/// `POST /api/sources/:name/capture` — `target` is whichever URL
/// segment the caller sent; [`BackupService::resolve_capture_target`]
/// already accepts either a bare connector type or a configured source
/// name (same lookup `dbs capture` uses CLI-side), so both routes share
/// one implementation. Resolves `target` for real before starting the
/// job (mirrors `cmd_capture`'s own resolve-then-report order) so an
/// unknown connector/source gets a specific 400, not a job that starts
/// only to fail with the generic #99 message.
pub(super) async fn start_capture_job(
    state: &AppState,
    target: String,
    remote: bool,
) -> Result<Json<JobSnapshot>, ApiError> {
    require_setup_enabled(state)?;
    let config = state.config.current();
    let target_for_job = target.clone();
    let view = remote.then(|| state.remote_view.clone());
    let result =
        state
            .job_manager
            .start(json!({"kind": "capture", "target": target}), move |job| {
                let mut storage = open_storage(&config).map_err(|e| e.to_string())?;
                let (registry, _report) = build_registry(&config);
                let runner = SubprocessRunner::new(&config);
                let service = BackupService::new(&mut storage, &config, &registry, &runner);
                let (_rc, spec) = service
                    .resolve_capture_target(&target_for_job)
                    .map_err(|e| e.to_string())?;
                if spec.secret_key.is_empty() {
                    return Err(format!(
                        "{target_for_job:?}'s connector declares no secret_key for its capture"
                    ));
                }
                let path = capture_target_path(&config, &target_for_job, &spec).map_err(|e| e.1)?;
                crate::setup::run_capture_job(&job, &spec, &path, view.as_deref())?;
                register_capture(&config, &spec, &path).map_err(|e| e.1)?;
                job.emit(json!({
                    "line": format!("Signed in \u{2014} {} set.", spec.secret_key)
                }));
                Ok(())
            });
    match result {
        Ok(job) => Ok(Json(job.snapshot())),
        Err(JobAlreadyRunning) => Err(job_already_running_error()),
    }
}

/// `?remote=true` runs the capture browser headless and streams it to the UI
/// (`/api/capture/view`, `/api/capture/input`) instead of opening a window
/// on the server host.
#[derive(Deserialize, Default)]
pub(super) struct CaptureOpts {
    #[serde(default)]
    remote: bool,
}

pub(super) async fn capture_connector(
    State(state): State<AppState>,
    Path(type_): Path<String>,
    Query(opts): Query<CaptureOpts>,
) -> Result<Json<JobSnapshot>, ApiError> {
    start_capture_job(&state, type_, opts.remote).await
}

pub(super) async fn capture_source(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(opts): Query<CaptureOpts>,
) -> Result<Json<JobSnapshot>, ApiError> {
    start_capture_job(&state, name, opts.remote).await
}

#[derive(Deserialize, Default)]
pub(super) struct ViewQuery {
    #[serde(default)]
    since: u64,
    /// Seconds to wait for a newer frame (long poll); 0 answers at once.
    #[serde(default)]
    wait: u64,
}

/// Longest a `wait` may hold a request open.
const MAX_VIEW_WAIT_SECS: u64 = 25;

/// `GET /api/capture/view?since=N&wait=S` — whether a remote capture
/// browser is running and, if its newest screencast frame is newer than
/// `since`, that frame as a base64 JPEG. With `wait`, a running browser
/// with nothing new holds the request until a frame arrives or `wait`
/// seconds pass, so the page shows frames as they come with no polling
/// delay.
pub(super) async fn capture_view(
    State(state): State<AppState>,
    Query(q): Query<ViewQuery>,
) -> Result<Json<Value>, ApiError> {
    require_setup_enabled(&state)?;
    let wait = Duration::from_secs(q.wait.min(MAX_VIEW_WAIT_SECS));
    let view = state.remote_view.wait_frame(q.since, wait).await;
    Ok(Json(json!({
        "active": view.active,
        "seq": view.frame.as_ref().map(|f| f.seq),
        "jpeg": view.frame.map(|f| f.jpeg_b64),
    })))
}

/// One command or a batch, in the order to replay them.
#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum InputBody {
    One(Input),
    Many(Vec<Input>),
}

/// `POST /api/capture/input` — forwards a click, key, scroll or
/// done/cancel (or an ordered array of them) to the remote capture
/// browser.
pub(super) async fn capture_input(
    State(state): State<AppState>,
    Json(body): Json<InputBody>,
) -> Result<StatusCode, ApiError> {
    require_setup_enabled(&state)?;
    let inputs = match body {
        InputBody::One(one) => vec![one],
        InputBody::Many(many) => many,
    };
    state.remote_view.send_all(&inputs).map_err(|e| match e {
        SendError::Inactive => {
            ApiError(StatusCode::CONFLICT, "no capture browser is running".into())
        }
        SendError::Invalid(why) => ApiError(StatusCode::BAD_REQUEST, why.into()),
        SendError::Busy => ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "the capture browser is still starting".into(),
        ),
        SendError::Gone => ApiError(StatusCode::GONE, "the capture browser has exited".into()),
    })?;
    Ok(StatusCode::NO_CONTENT)
}

/// Writes `data` to `path`, creating parent directories first — the
/// captures directory (`<base_dir>/captures/`) won't exist on a fresh
/// server until the first import.
pub(super) fn write_capture_file(path: &FsPath, data: &[u8]) -> Result<(), ApiError> {
    let fail = |what: &str, p: &FsPath, e: std::io::Error| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not {what} {}: {e}", p.display()),
        )
    };
    if let Some(parent) = path.parent() {
        crate::setup::ensure_private_dir(parent)
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    }
    crate::setup::write_private(path, data).map_err(|e| fail("write", path, e))
}

/// Where a capture or import for `target` is stored: the connector's
/// declared `AuthCapture::target_path`, or a default under
/// `<base_dir>/captures/` (every real connector today declares none).
///
/// Returned without Windows' `\\?\` verbatim prefix (which `base_dir`
/// carries once canonicalized): the path goes to Chromium and into
/// `.env` for Python, and Chromium given a `\\?\` profile directory
/// silently fails to save cookies, so a captured login was lost.
pub(crate) fn capture_target_path(
    config: &dbs_core::Config,
    target: &str,
    spec: &AuthCapture,
) -> Result<PathBuf, ApiError> {
    if !spec.target_path.is_empty() {
        return Ok(PathBuf::from(&spec.target_path));
    }
    let suffix = match spec.kind.as_str() {
        "browser_session" => "session",
        "browser_cookies" => "cookies.txt",
        "browser_storage_state" => "storage_state.json",
        other => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unsupported capture kind: {other:?}"),
            ))
        }
    };
    let path = config
        .base_dir
        .join("captures")
        .join(format!("{target}-{suffix}"));
    Ok(PathBuf::from(dbs_core::display_path(&path)))
}

/// Points the capture's secret (`spec.secret_key`) at `path` in the
/// env file, so the connector finds the session on its next run.
pub(super) fn register_capture(
    config: &dbs_core::Config,
    spec: &AuthCapture,
    path: &FsPath,
) -> Result<(), ApiError> {
    crate::envfile::set_var(
        &config.env_file_path(),
        &spec.secret_key,
        &path.to_string_lossy(),
    )
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

/// Validates an uploaded session artifact for capture `kind` and writes it
/// to `target_path` (owner-only). Nothing is written when validation fails.
pub(super) fn store_capture(kind: &str, data: &[u8], target_path: &FsPath) -> Result<(), ApiError> {
    let bad = |e: String| ApiError(StatusCode::BAD_REQUEST, e);
    match kind {
        "browser_session" => crate::setup::extract_session_zip(data, target_path).map_err(bad),
        "browser_cookies" => {
            crate::setup::validate_netscape_cookies(&String::from_utf8_lossy(data)).map_err(bad)?;
            write_capture_file(target_path, data)
        }
        _ => {
            crate::setup::validate_storage_state(&String::from_utf8_lossy(data)).map_err(bad)?;
            write_capture_file(target_path, data)
        }
    }
}

/// Removes a file or directory we own, never following a symlink.
pub(super) fn discard(path: &FsPath) {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => drop(std::fs::remove_dir_all(path)),
        Ok(_) => drop(std::fs::remove_file(path)),
        Err(_) => {}
    }
}

pub(super) static IMPORT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(super) fn fs_rename(from: &FsPath, to: &FsPath) -> std::io::Result<()> {
    std::fs::rename(from, to)
}

pub(super) type Rename<'a> = &'a dyn Fn(&FsPath, &FsPath) -> std::io::Result<()>;

/// Stores a capture at `path` and runs `register`, all or nothing: the upload
/// is staged beside `path`, swapped in with the previous capture kept aside as
/// `<name>.old`, and if `register` fails the previous capture is restored (or
/// the new one removed), so a failed save never leaves partial credential
/// state. A backup that cannot be restored is kept, never deleted, and blocks
/// later imports until someone resolves it. Errors name files only, never
/// paths or contents. `rename` is injectable so tests can fail it.
pub(super) fn install_capture(
    kind: &str,
    data: &[u8],
    path: &FsPath,
    rename: Rename,
    register: impl FnOnce() -> Result<(), ApiError>,
) -> Result<(), ApiError> {
    let sibling = |suffix: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(suffix);
        PathBuf::from(p)
    };
    let (staged, backup) = (sibling(".new"), sibling(".old"));
    let backup_name = backup
        .file_name()
        .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
    // One import at a time: concurrent saves would share the staging paths.
    let _guard = IMPORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let io = |e: std::io::Error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    if std::fs::symlink_metadata(&backup).is_ok() {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "an earlier import left an unresolved backup ({backup_name}) in the captures \
                 directory; it may be the only copy of the previous capture. Restore it \
                 (rename it over the capture) or remove it, then import again"
            ),
        ));
    }
    discard(&staged);
    if let Err(e) = store_capture(kind, data, &staged) {
        discard(&staged);
        return Err(e);
    }
    let had_previous = std::fs::symlink_metadata(path).is_ok();
    if had_previous {
        rename(path, &backup).map_err(|e| {
            discard(&staged);
            io(e)
        })?;
    }
    // Undo the swap. When the previous capture cannot be put back, keep the
    // backup and say so instead of silently losing it.
    let restore = |cause: ApiError| {
        discard(path);
        if had_previous && rename(&backup, path).is_err() {
            return ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "import failed ({}) and the previous capture could not be restored; \
                     it is preserved as {backup_name}. Rename it back over the capture \
                     before importing again",
                    cause.1
                ),
            );
        }
        cause
    };
    if let Err(e) = rename(&staged, path) {
        discard(&staged);
        return Err(restore(io(e)));
    }
    if let Err(e) = register() {
        return Err(restore(e));
    }
    discard(&backup);
    Ok(())
}

/// Reads the single `file` field of an upload.
pub(super) async fn read_upload(mut multipart: Multipart) -> Result<Vec<u8>, ApiError> {
    let bad = |e: String| ApiError(StatusCode::BAD_REQUEST, e);
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| bad(e.to_string()))?
    {
        if field.name() == Some("file") {
            return Ok(field
                .bytes()
                .await
                .map_err(|e| bad(e.to_string()))?
                .to_vec());
        }
    }
    Err(bad("no \"file\" field in the upload".to_string()))
}

/// Shared body for `POST /api/connectors/:type/import` and
/// `POST /api/sources/:name/import` — `apiUpload`'s (`app.js`)
/// counterpart to live capture for a headless server: `dbs capture` on
/// a machine with a display produces a session artifact, uploaded here
/// as a single `multipart/form-data` `file` field. Validated with the
/// same functions `dbs-web::setup` already built for this
/// (`validate_netscape_cookies`/`validate_storage_state`/
/// `extract_session_zip`), written to `AuthCapture::target_path` (or a
/// default under `<base_dir>/captures/` when the connector doesn't
/// declare one — every real connector today doesn't), and registered
/// as a secret via `dbs-web::envfile` keyed by `AuthCapture::secret_key`
/// — exactly what the issue body specifies.
pub(super) async fn import_capture(
    state: &AppState,
    target: String,
    multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    require_setup_enabled(state)?;
    let data = read_upload(multipart).await?;

    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, ApiError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let (_rc, spec) = service.resolve_capture_target(&target)?;

        if spec.secret_key.is_empty() {
            return Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{target:?}'s connector declares no secret_key for its capture"),
            ));
        }

        let target_path = capture_target_path(&config, &target, &spec)?;
        store_capture(&spec.kind, &data, &target_path)?;
        register_capture(&config, &spec, &target_path)?;

        Ok(json!({
            "note": format!("Imported \u{2014} {} set.", spec.secret_key),
        }))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

pub(super) async fn import_connector(
    State(state): State<AppState>,
    Path(type_): Path<String>,
    multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    import_capture(&state, type_, multipart).await
}

pub(super) async fn import_source(
    State(state): State<AppState>,
    Path(name): Path<String>,
    multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    import_capture(&state, name, multipart).await
}

// -- export (issue #176) --------------------------------------------------
