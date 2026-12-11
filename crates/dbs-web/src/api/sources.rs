//! `/api` sources handlers.

use super::*;

/// `GET /api/connectors` — every loadable connector, `type`/`label`/
/// `capabilities`/`secret_keys`/`auth_capture`/... per
/// `BackupService::list_connectors`. `app.js`'s `refreshStatus`,
/// `loadConnectorsPanel`, and `loadAddForm` all fetch this as a flat
/// array (`conns.map((c) => [c.type, c])`, `items.forEach((c) => ...)`),
/// so the `Vec<ConnectorInfo>` is returned as-is rather than wrapped in
/// an envelope.
pub(super) async fn connectors(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let rows = service.list_connectors();
        let mut value = serde_json::to_value(rows).unwrap_or(Value::Null);
        if let Some(list) = value.as_array_mut() {
            for row in list {
                annotate_install_requirements(row, &registry);
            }
        }
        Ok(value)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

/// Adds `install_requirements` (the labels of what the Install button
/// would run: pip packages, plus `chromium` for Playwright) and
/// `needs_install` to one `/api/connectors` row, from the connector's
/// declared handshake. Without this the UI had no way to tell a
/// connector with nothing to install (Pinboard, Raindrop, ...) from one
/// that needs Python packages, so it offered Install on every one.
/// This says what is *declared*, not whether it is already installed:
/// checking that would mean spawning Python per connector on every list.
pub(super) fn annotate_install_requirements(
    row: &mut Value,
    registry: &dbs_core::ConnectorRegistry,
) {
    let Some(obj) = row.as_object_mut() else {
        return;
    };
    let Some(type_) = obj.get("type").and_then(Value::as_str) else {
        return;
    };
    let mut requirements: Vec<String> = Vec::new();
    if let Some(rc) = registry.get(type_) {
        requirements.extend(rc.handshake.pip_requirements.iter().cloned());
        if rc.handshake.needs_playwright_browser {
            requirements.push("chromium (Playwright)".to_string());
        }
    }
    obj.insert("needs_install".to_string(), json!(!requirements.is_empty()));
    obj.insert("install_requirements".to_string(), json!(requirements));
}

/// `GET /api/sources` — every configured source, `name`/`type`/
/// `enabled`/`schedule`/`backed_up` per `BackupService::list_sources`.
/// `app.js`'s `loadSourceDetail` fetches this as a flat array too.
pub(super) async fn sources(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let rows = service.list_sources()?;
        Ok(serde_json::to_value(rows).unwrap_or(Value::Null))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

/// Request body for `POST /api/sources` — matches exactly what
/// `app.js`'s add-source form submit sends (`loadAddForm`'s submit
/// handler): `name`/`type`/`options`/`store_media`/`max_media_mb`/
/// `requires_vpn`.
#[derive(Deserialize)]
pub(super) struct CreateSourceRequest {
    name: String,
    #[serde(rename = "type")]
    type_: String,
    #[serde(default)]
    options: HashMap<String, Value>,
    #[serde(default)]
    store_media: bool,
    #[serde(default)]
    max_media_mb: u32,
    #[serde(default)]
    requires_vpn: bool,
}

/// `POST /api/sources` — bridges `BackupService::add_source`. On
/// success returns `{"name": ..., "type": ...}`, which is all the
/// frontend's success toast (`Added ${sc.name} (${sc.type})`) reads.
pub(super) async fn create_source(
    State(state): State<AppState>,
    Json(body): Json<CreateSourceRequest>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let name = body.name.clone();
    let type_ = body.type_.clone();
    tokio::task::spawn_blocking(move || -> Result<(), DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        service.add_source(
            &body.name,
            &body.type_,
            &body.options,
            body.store_media,
            body.max_media_mb,
            body.requires_vpn,
        )
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    reload_config(&state)?;
    Ok(Json(json!({"name": name, "type": type_})))
}

/// Makes a just-written `dbs.toml` the config every later request sees.
/// Without this the edit only took effect after `dbs serve` restarted:
/// a new source didn't appear and couldn't be backed up. The write itself
/// already succeeded by the time this runs, so a failure here says so
/// rather than implying nothing was saved.
pub(super) fn reload_config(state: &AppState) -> Result<(), ApiError> {
    state.config.reload().map_err(|e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("saved to the config file, but reloading it failed: {e}"),
        )
    })
}

/// `DELETE /api/sources/:name` — bridges `BackupService::remove_source`,
/// deleting the `[sources.NAME]` block from the config file in place.
/// On success returns `{"name": ...}`, matching `create_source`'s shape.
pub(super) async fn delete_source(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let name_for_task = name.clone();
    tokio::task::spawn_blocking(move || -> Result<(), DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        service.remove_source(&name_for_task)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    reload_config(&state)?;
    Ok(Json(json!({"name": name})))
}

/// Request body for `PATCH /api/sources/:name` — `app.js`'s
/// `setSourceEnabled` sends exactly `{enabled}`.
#[derive(Deserialize)]
pub(super) struct UpdateSourceRequest {
    enabled: bool,
}

/// `PATCH /api/sources/:name` — bridges `BackupService::set_source_enabled`,
/// flipping the source's `enabled` flag in the config file in place. On
/// success returns `{"name": ..., "enabled": ...}`.
pub(super) async fn update_source(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<UpdateSourceRequest>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let name_for_task = name.clone();
    let enabled = body.enabled;
    tokio::task::spawn_blocking(move || -> Result<(), DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        service.set_source_enabled(&name_for_task, enabled)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    reload_config(&state)?;
    Ok(Json(json!({"name": name, "enabled": enabled})))
}

// -- secrets (issue #173) ------------------------------------------------

/// `type -> secret_keys` for every registered connector.
pub(super) type SecretKeysByType = HashMap<String, Vec<String>>;
/// Connector type -> the secret key its interactive login capture fills in.
pub(super) type CaptureKeyByType = HashMap<String, String>;
/// Capture secret key -> the cookie that proves its session is signed in.
pub(super) type LoginCookieByKey = HashMap<String, String>;
