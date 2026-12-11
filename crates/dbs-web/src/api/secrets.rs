//! `/api` secrets handlers.

use super::*;

/// Every secret key any *registered* connector declares (sorted,
/// deduped), alongside a `type -> secret_keys` map used to figure out
/// which configured *sources* need which key. Shared by every `/api/secrets`
/// handler so "is this a real secret key" is answered from one place —
/// the live registry, not a hardcoded list this module would have to
/// keep in sync by hand.
pub(super) fn allowed_secret_keys(
    config: &dbs_core::Config,
) -> Result<
    (
        Vec<String>,
        SecretKeysByType,
        CaptureKeyByType,
        LoginCookieByKey,
    ),
    DbsError,
> {
    // Registry only: no storage is opened, so rejecting a request leaves the
    // production database untouched.
    let (registry, _report) = build_registry(config);
    let mut keys_by_type = HashMap::new();
    let mut capture_by_type = HashMap::new();
    let mut login_cookie_by_key = HashMap::new();
    let mut allowed: Vec<String> = Vec::new();
    for c in registry.all() {
        keys_by_type.insert(c.type_.clone(), c.handshake.secret_keys.clone());
        if let Some(capture) = &c.handshake.auth_capture {
            capture_by_type.insert(c.type_.clone(), capture.secret_key.clone());
            if !capture.login_cookie.is_empty() {
                login_cookie_by_key
                    .insert(capture.secret_key.clone(), capture.login_cookie.clone());
            }
        }
        for key in &c.handshake.secret_keys {
            if !allowed.contains(key) {
                allowed.push(key.clone());
            }
        }
    }
    allowed.sort();
    Ok((allowed, keys_by_type, capture_by_type, login_cookie_by_key))
}

/// `GET /api/secrets` — `secrets`: one entry per secret key a
/// *configured* source's connector actually needs (`name`/`set`/
/// `in_env_file`/`in_process_env`/`sources`, matching `loadSecrets`'s
/// (`app.js`) per-row rendering exactly); `allowed`: every secret key
/// any *registered* connector declares, configured or not — the wider
/// list `loadSecrets`' "Set another key" picker draws from. `saved`: the
/// subset of `allowed` that already has a value (`.env` or process env),
/// used by the Add-source flow before any source needs the key. `env_file`
/// is the `.env` path being read/written, shown as-is in the UI.
/// `unresolved_source_types` is every distinct `type` a configured
/// source names that no discovered connector answers to — an empty
/// `secrets` list is ambiguous between "genuinely nothing needs a key"
/// and "the connector registry couldn't resolve this source's type at
/// all" (e.g. the binary isn't on `PATH`/`connectors_dir`), and only
/// this field lets `loadSecrets` tell the two apart instead of quietly
/// claiming no key is required.
pub(super) async fn secrets(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let allow_setup = state.allow_setup;
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let (allowed, keys_by_type, capture_by_type, login_cookie_by_key) =
            allowed_secret_keys(&config)?;

        let mut sources_by_key: HashMap<String, Vec<String>> = HashMap::new();
        let mut names: Vec<&String> = config.sources.keys().collect();
        names.sort();
        for name in names {
            let sc = &config.sources[name];
            for key in keys_by_type.get(&sc.type_).into_iter().flatten() {
                sources_by_key
                    .entry(key.clone())
                    .or_default()
                    .push(name.clone());
            }
        }

        let mut unresolved_types: Vec<&str> = config
            .sources
            .values()
            .map(|sc| sc.type_.as_str())
            .filter(|t| !keys_by_type.contains_key(*t))
            .collect();
        unresolved_types.sort_unstable();
        unresolved_types.dedup();

        let env_path = config.env_file_path();
        let in_env_file = crate::envfile::read_keys(&env_path);
        let mut needed: Vec<&String> = sources_by_key.keys().collect();
        needed.sort();
        let secrets: Vec<Value> = needed
            .into_iter()
            .map(|key| {
                let is_in_env_file = in_env_file.contains(key);
                let is_in_process_env = std::env::var(key).is_ok();
                let mut entry = json!({
                    "name": key,
                    "set": is_in_env_file || is_in_process_env,
                    "in_env_file": is_in_env_file,
                    "in_process_env": is_in_process_env,
                    "sources": sources_by_key[key],
                    // The source "Sign in here" runs for: only when setup is on
                    // and its connector captures exactly this key.
                    "capture_source": allow_setup.then(|| {
                        sources_by_key[key].iter().find(|name| {
                            capture_by_type.get(&config.sources[*name].type_) == Some(key)
                        })
                    }).flatten(),
                });
                if let Some(kind) = SessionKind::of_key(key) {
                    let value = crate::envfile::read_value(&env_path, key)
                        .or_else(|| std::env::var(key).ok().filter(|v| !v.is_empty()));
                    let status = session_status(
                        kind,
                        value.as_deref(),
                        login_cookie_by_key.get(key).map_or("", String::as_str),
                        unix_now(),
                    );
                    entry["session"] = json!({
                        "kind": kind.as_str(),
                        "state": status.state,
                        "detail": status.detail,
                    });
                }
                entry
            })
            .collect();

        // Every allowed key that already has a value, whether or not a
        // configured source uses it yet. The Add-source flow needs this
        // to show "already saved" for a key the user set before creating
        // its source — `secrets` alone only covers keys in use.
        let saved: Vec<&String> = allowed
            .iter()
            .filter(|key| in_env_file.contains(*key) || std::env::var(key).is_ok())
            .collect();

        Ok(json!({
            "env_file": dbs_core::display_path(&env_path),
            "secrets": secrets,
            "allowed": allowed,
            "saved": saved,
            "unresolved_source_types": unresolved_types,
        }))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

/// Request body for `POST /api/secrets` — `app.js`'s `saveSecret` sends
/// exactly `{name, value}`.
#[derive(Deserialize)]
pub(super) struct SetSecretRequest {
    name: String,
    value: String,
}

/// `POST /api/secrets` — writes one secret to the `.env` file via
/// [`crate::envfile::set_var`], after checking `name` is a key some
/// registered connector actually declares (rejecting an arbitrary env
/// var name a client might try to inject). `shadowed_by_process_env`
/// mirrors `dbs_core::resolve_passphrase`'s own precedence: a
/// process-env value of the same name wins over `.env` at runtime, so
/// saving here wouldn't actually take effect until that's unset —
/// `saveSecret` (`app.js`) surfaces this as an informational toast, not
/// an error.
pub(super) async fn set_secret(
    State(state): State<AppState>,
    Json(body): Json<SetSecretRequest>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let name = body.name.clone();
    tokio::task::spawn_blocking(move || -> Result<(), ApiError> {
        let (allowed, ..) = allowed_secret_keys(&config)?;
        if !allowed.contains(&body.name) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!(
                    "{:?} is not a secret key any registered connector declares",
                    body.name
                ),
            ));
        }
        crate::envfile::set_var(&config.env_file_path(), &body.name, &body.value)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    let shadowed_by_process_env = std::env::var(&name).is_ok();
    Ok(Json(
        json!({"name": name, "shadowed_by_process_env": shadowed_by_process_env}),
    ))
}

/// `POST /api/secrets/:name/import` — uploads a session artifact (a
/// `cookies.txt` for `*_COOKIES_FILE`, a zipped profile for
/// `*_SESSION_DIR`) from the user's own machine, stores it owner-only
/// under `<base_dir>/captures/` and points the key at it. The key must be
/// a session-style key some registered connector declares.
pub(super) async fn import_secret(
    State(state): State<AppState>,
    Path(name): Path<String>,
    multipart: Multipart,
) -> Result<Json<Value>, ApiError> {
    require_setup_enabled(&state)?;
    let kind = SessionKind::of_key(&name).ok_or_else(|| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("{name:?} is not a session key (*_SESSION_DIR or *_COOKIES_FILE)"),
        )
    })?;
    let data = read_upload(multipart).await?;
    let config = state.config.current();
    tokio::task::spawn_blocking(move || -> Result<Value, ApiError> {
        let (allowed, ..) = allowed_secret_keys(&config)?;
        if !allowed.contains(&name) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("{name:?} is not a secret key any registered connector declares"),
            ));
        }
        let file = name.to_ascii_lowercase().replace('_', "-");
        let path = config.base_dir.join("captures").join(file);
        let path = PathBuf::from(dbs_core::display_path(&path));
        let capture_kind = match kind {
            SessionKind::Dir => "browser_session",
            SessionKind::Cookies => "browser_cookies",
        };
        install_capture(capture_kind, &data, &path, &fs_rename, || {
            crate::envfile::set_var(&config.env_file_path(), &name, &path.to_string_lossy())
                .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        })?;
        Ok(json!({ "note": format!("Imported \u{2014} {name} set.") }))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    .map(Json)
}

pub(super) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// `DELETE /api/secrets/:name` — removes one secret from the `.env`
/// file via [`crate::envfile::unset_var`]. Unlike `set_secret`, `name`
/// isn't checked against the registered-connector allow-list: clearing
/// a stray/no-longer-declared key someone previously saved should still
/// work, matching `unset_var`'s own "missing key is a no-op, not an
/// error" contract.
pub(super) async fn delete_secret(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let name_for_task = name.clone();
    let removed = tokio::task::spawn_blocking(move || -> Result<bool, ApiError> {
        crate::envfile::unset_var(&config.env_file_path(), &name_for_task)
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(json!({"name": name, "removed": removed})))
}

// -- backup trigger + progress (issue #174) ------------------------------
