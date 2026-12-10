//! The `/api` route layer (issue #170, first slice of #169's umbrella)
//! — bridges the shipped SPA's `fetch("/api/...")` calls into
//! `dbs-core`'s existing, synchronous `BackupService`/`Storage`/
//! `ConnectorRegistry` APIs. Every handler in this module follows the
//! same shape: clone `AppState::config` (cheap, `Arc`-backed), open a
//! fresh `SqliteStorage` + build a fresh `ConnectorRegistry`/
//! `SubprocessRunner`/`BackupService` inside a [`tokio::task::spawn_blocking`]
//! closure (per `lib.rs`'s module doc-comment: `dbs-core` stays fully
//! synchronous, nothing in it needs to know Tokio exists), and returns
//! the result as JSON.
//!
//! This module covers the read-only dashboard endpoints — `meta`,
//! `status`, `metrics`, `history`, `vpn`, `verify` — the smallest,
//! lowest-risk slice of #169's full `/api` surface, and the one that
//! establishes the async/sync bridging pattern every other slice
//! (#171-#177) reuses.

use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Multipart, Path, Query, RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Json, Redirect, Response};
use axum::routing::{delete, get, post};
use axum::Router;
use serde::Deserialize;
use serde_json::{json, Value};

use dbs_core::service::{BackupAllOptions, BackupService, BackupSourceOptions, ProgressSink};
use dbs_core::{
    get_exporter, in_named_netns, named_netns_exists, AuthCapture, CancelToken, DbsError,
    ExportQuery, ItemRow, ProgressEvent, SqliteStorage, Storage, SubprocessRunner, VpnGuard,
    CURRENT_API_VERSION,
};

use crate::build_registry;
use crate::jobs::{Job, JobAlreadyRunning, JobSnapshot};
use crate::remote_view::{Input, SendError};
use crate::setup::{session_status, SessionKind};
use crate::AppState;

/// Export formats `dbs export --format` accepts (`dbs-cli/src/main.rs`'s
/// own doc comment on that flag is the source of truth this list
/// mirrors — there's no canonical list exported from `dbs-core` today).
const EXPORT_FORMATS: &[&str] = &[
    "json", "ndjson", "csv", "markdown", "archive", "obsidian", "wiki",
];

/// Every `/api` failure becomes one JSON shape: `{"detail": "..."}"`
/// with a status code chosen from the underlying [`DbsError`] variant.
/// `Config`/`Load`/`Run` map to 400 (the request or its target source
/// is the problem); `Storage`/`Connector` map to 500 (something on
/// this server's side went wrong, not the caller's). The key is
/// `detail`, not `error` — the shipped frontend's `api()`/`apiUpload()`
/// helpers (`app.js`) read `(await res.json()).detail` on a non-OK
/// response (the reference is a FastAPI app; this mirrors
/// `HTTPException`'s default error body shape), so `error` would
/// silently swallow every server-side error message the frontend was
/// built to show, falling back to a bare HTTP status text instead.
#[derive(Debug)]
pub(crate) struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"detail": self.1}))).into_response()
    }
}

impl From<DbsError> for ApiError {
    fn from(e: DbsError) -> Self {
        let status = match &e {
            DbsError::Config(_) | DbsError::Load(_) | DbsError::Run(_) => StatusCode::BAD_REQUEST,
            DbsError::Storage(_) | DbsError::Connector(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        ApiError(status, e.to_string())
    }
}

/// Opens a fresh `SqliteStorage` against `config.database` and migrates
/// it — the same two calls every `dbs-cli` `cmd_*` function starts
/// with. A fresh connection per request (rather than one shared,
/// `Mutex`-guarded connection in `AppState`) matches how the CLI
/// already treats storage: cheap to open, no long-lived lock a slow
/// request could hold across others.
pub(crate) fn open_storage(config: &dbs_core::Config) -> Result<SqliteStorage, DbsError> {
    let mut storage = SqliteStorage::open(&config.database_location())?;
    storage.migrate()?;
    Ok(storage)
}

#[cfg(feature = "research")]
mod research;

mod backup;
mod export;
mod read;
mod secrets;
mod setup;
mod sources;
#[cfg(test)]
mod tests;

pub(crate) use backup::*;
use export::*;
use read::*;
use secrets::*;
pub(crate) use setup::*;
use sources::*;

pub(crate) fn router() -> Router<AppState> {
    let r = Router::new()
        .route("/api/meta", get(meta))
        .route("/api/status", get(status))
        .route("/api/metrics", get(metrics))
        .route("/api/history", get(history))
        .route("/api/vpn", get(vpn))
        .route("/api/verify", get(verify))
        .route("/api/items", get(items))
        .route("/api/items/:id", get(item_detail))
        .route("/api/media/:id", get(media))
        .route("/api/thumb/:id", get(thumb))
        .route("/api/connectors", get(connectors))
        .route("/api/sources", get(sources).post(create_source))
        .route(
            "/api/sources/:name",
            delete(delete_source).patch(update_source),
        )
        .route("/api/sources/:name/tags", get(source_tags))
        .route("/api/secrets", get(secrets).post(set_secret))
        .route("/api/secrets/:name", delete(delete_secret))
        .route("/api/secrets/:name/import", post(import_secret))
        .route("/api/backup", post(start_backup))
        .route("/api/backup/current", get(current_backup))
        .route("/api/backup/:id/cancel", post(cancel_backup))
        .route("/api/connectors/:type/install", post(install_connector))
        .route("/api/connectors/:type/capture", post(capture_connector))
        .route("/api/sources/:name/capture", post(capture_source))
        .route("/api/capture/view", get(capture_view))
        .route("/api/capture/input", post(capture_input))
        .route("/api/connectors/:type/import", post(import_connector))
        .route("/api/sources/:name/import", post(import_source))
        .route("/api/export", get(export_download))
        .route("/api/export/profiles", get(export_profiles))
        .route("/api/export-notes", post(export_notes_route));
    #[cfg(feature = "research")]
    let r = research::routes(r);
    r
}
