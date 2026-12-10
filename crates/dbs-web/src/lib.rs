//! Web app for `dbs serve` (issue #79), mirroring the shape of the
//! reference's `dbs.web.app.create_app`. The [`jobs`] module (issue
//! #80) adds the background-job manager + SSE primitive long-running
//! `/api` routes build on; the [`auth`] module (issue #81) adds the
//! security gate every route in this router — including the static
//! SPA and `/api` — runs behind; the [`api`] module (issue #170, first
//! slice of #169's umbrella) is the actual `/api` route layer bridging
//! into `dbs-core`. This crate root serves the static single-page app
//! (`GET /` renders `index.html` with its `{{v}}` cache-bust
//! placeholder substituted, mirroring the reference's `index()` route;
//! `GET /static/<name>` serves the SPA's other assets) and assembles
//! the full [`router`].
//!
//! The static assets themselves (`static/index.html`, `static/app.js`,
//! `static/style.css`) are an unmodified copy of the reference's
//! `dbs/web/static/*` — a hand-written vanilla-JS SPA, not a build
//! pipeline output. Its `fetch("/api/...")` calls only resolve against
//! whichever slice of #169's umbrella has landed so far — see
//! `gap-analysis.md`'s Web tier rows for what's real today. Shipping it
//! unmodified from #79 onward meant every later `/api` issue landed
//! against a frontend that was already real instead of needing its own
//! follow-up port.
//!
//! # Sync/async boundary
//!
//! This is the first async code in the workspace — everything else
//! (`dbs-core`, `dbs-cli`'s non-`serve` commands) is deliberately
//! synchronous (see the `reqwest::blocking` decision behind issue #22).
//! The boundary is drawn at the `dbs serve` CLI entry point: `dbs-cli`
//! stays fully synchronous everywhere else, and only `cmd_serve`
//! constructs a dedicated Tokio runtime to drive this crate's async
//! [`serve`]. Every [`api`] handler crosses into `dbs-core`'s
//! synchronous, `&mut dyn Storage`-based API via
//! `tokio::task::spawn_blocking` at the call site, not by growing
//! `dbs-core` an async-facing wrapper — `dbs-core` has no reason to
//! know Tokio exists.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Path as AxumPath, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;

pub mod api;
pub mod auth;
mod config_handle;
pub mod envfile;
pub mod jobs;
mod remote_view;
mod scheduler;
pub mod setup;
pub mod thumbs;

pub use auth::Origin;
use auth::SecurityConfig;

const INDEX_HTML: &str = include_str!("../static/index.html");

struct StaticAsset {
    name: &'static str,
    bytes: &'static [u8],
    content_type: &'static str,
}

const STATIC_ASSETS: &[StaticAsset] = &[
    StaticAsset {
        name: "app.js",
        bytes: include_bytes!("../static/app.js"),
        content_type: "text/javascript; charset=utf-8",
    },
    StaticAsset {
        name: "style.css",
        bytes: include_bytes!("../static/style.css"),
        content_type: "text/css; charset=utf-8",
    },
];

/// Shared across every handler via Axum's `State` extractor — cheap to
/// clone (`Config` is `Arc`-wrapped) since Axum clones it out per
/// request.
#[derive(Clone)]
pub(crate) struct AppState {
    /// Substituted for `index.html`'s `{{v}}` placeholder, cache-busting
    /// `/static` asset links on every process restart. The reference
    /// derives this from the static files' on-disk mtimes; these assets
    /// are compiled into the binary rather than read from disk at
    /// runtime, so there's no mtime to read — the process start time
    /// serves the same purpose (changes exactly when the served assets
    /// could have changed, i.e. on every new build/restart).
    cache_stamp: String,
    /// Loaded at `dbs serve` startup (issue #170) and reloaded whenever
    /// the UI edits `dbs.toml`. Each `/api` handler takes one snapshot
    /// with `current()` and opens its own fresh `Storage`/
    /// `ConnectorRegistry` from it, matching how each `dbs-cli` `cmd_*`
    /// function treats config.
    pub(crate) config: config_handle::ConfigHandle,
    /// `dbs serve --no-setup` inverted — reported by `/api/meta` and
    /// (issue #175) gates whether the in-UI setup routes actually work.
    pub(crate) allow_setup: bool,
    /// `dbs serve --schedule` — reported by `/api/meta`. The scheduler
    /// itself isn't wired into this app skeleton yet (`cmd_serve`'s own
    /// stderr note), so this is honest metadata, not a live toggle.
    pub(crate) scheduler_enabled: bool,
    /// The at-most-one-running-job primitive (issue #80) `/api/backup`
    /// (issue #174) starts a `BackupService::backup_source`/`backup_all`
    /// run on. Shared (not per-request) so a second `POST /api/backup`
    /// while one is running is actually refused, and so `/api/backup/current`
    /// can find whatever's in flight after a page reload. Also backs
    /// every in-UI setup job (issue #175's connector install/capture,
    /// and issue #177's research-deps install / NotebookLM login) —
    /// they all stream through the same `/api/setup/:id/stream` mount
    /// `app.js`'s `streamSetup` always uses.
    pub(crate) job_manager: Arc<jobs::JobManager>,
    /// The in-app login capture's browser view (frames out, input in).
    pub(crate) remote_view: Arc<remote_view::RemoteView>,
    /// A *separate* job manager (issue #177) for the main research
    /// pipeline run (`POST /api/research`) specifically — kept apart
    /// from `job_manager` because `/api/research/current` and the
    /// `end` event on `/api/research/:id/stream` need a
    /// research-specific snapshot shape (`result`, singular, not
    /// `results`); sharing the generic manager would risk
    /// `/api/research/current` reporting back an unrelated backup or
    /// connector-install job that happened to start more recently.
    #[cfg(feature = "research")]
    pub(crate) research_job_manager: Arc<jobs::JobManager>,
}

fn cache_stamp_now() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().to_string())
        .unwrap_or_else(|_| "0".to_string())
}

/// `dbs serve`'s full runtime options (issue #170) — everything the
/// `/api` layer (see [`api`]) needs beyond `host`/`port`/`token`, which
/// [`router`]/[`serve`] keep as their own separate parameters since
/// they're wire-protocol concerns (bind address, auth), not app state.
pub struct ServeOptions {
    pub config: dbs_core::Config,
    /// `dbs serve --no-setup` inverted.
    pub allow_setup: bool,
    /// `dbs serve --schedule`.
    pub schedule: bool,
    /// `dbs serve --public-origin`: the origin a TLS-terminating proxy
    /// serves this app at; `None` when reached directly over plain HTTP.
    pub public_origin: Option<Origin>,
}

/// Builds the full app router: `GET /` (the SPA shell), `GET /static/<name>`
/// (its JS/CSS), and the `/api` layer ([`api::router`]) — all behind
/// [`auth::security_gate`]. `token` is `dbs serve --token`; `None`
/// means the DNS-rebinding Host check stays strict (loopback only) and
/// every `/api` request is unauthenticated (fine for the loopback-only
/// default; refused at the `dbs serve` CLI layer otherwise).
pub fn router(token: Option<String>, opts: ServeOptions) -> Router {
    let security_config = Arc::new(SecurityConfig::new(token, opts.public_origin.clone()));
    let job_manager = Arc::new(jobs::JobManager::new());
    #[cfg(feature = "research")]
    let research_job_manager = Arc::new(jobs::JobManager::new());
    let config = config_handle::ConfigHandle::new(opts.config);
    if opts.schedule {
        scheduler::spawn(
            config.clone(),
            job_manager.clone(),
            scheduler::TICK_INTERVAL,
        );
    }
    let state = AppState {
        cache_stamp: cache_stamp_now(),
        config,
        allow_setup: opts.allow_setup,
        scheduler_enabled: opts.schedule,
        job_manager: job_manager.clone(),
        remote_view: Arc::default(),
        #[cfg(feature = "research")]
        research_job_manager,
    };
    Router::new()
        .route(
            "/api/login",
            post(auth::login).with_state(security_config.clone()),
        )
        .route("/", get(index))
        .route("/static/:name", get(static_asset))
        .merge(api::router())
        .with_state(state)
        .nest("/api/backup", jobs::sse_router(job_manager.clone()))
        .nest("/api/setup", jobs::sse_router(job_manager))
        .layer(axum::middleware::from_fn_with_state(
            security_config,
            auth::security_gate,
        ))
}

async fn index(State(state): State<AppState>) -> Response {
    let html = INDEX_HTML.replace("{{v}}", &state.cache_stamp);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
        .into_response()
}

async fn static_asset(AxumPath(name): AxumPath<String>) -> Response {
    match STATIC_ASSETS.iter().find(|a| a.name == name) {
        Some(asset) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, asset.content_type)],
            asset.bytes,
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

/// Binds `host:port` and serves the app skeleton until the process
/// stops (Ctrl+C, or a signal) — mirrors the reference's blocking
/// `uvicorn.run`. Returns only on a bind/accept error.
///
/// `host` is resolved through [`std::net::ToSocketAddrs`], which for a
/// bare hostname defers to the OS resolver — on a host where that
/// resolver prefers IPv6, binding the literal string `"localhost"` can
/// land on `[::1]` instead of `127.0.0.1`, silently refusing IPv4
/// callers (observed as CI-only flakiness that a local run's resolver
/// order didn't reproduce). `""`/`"localhost"` are normalized to the
/// literal `127.0.0.1` here so the bind address is deterministic
/// regardless of resolver configuration; any other host (an explicit
/// IP, or a real non-loopback name) passes through unchanged.
pub async fn serve(
    host: &str,
    port: u16,
    token: Option<String>,
    opts: ServeOptions,
) -> std::io::Result<()> {
    let host = if host.is_empty() || host == "localhost" {
        "127.0.0.1"
    } else {
        host
    };
    let listener = tokio::net::TcpListener::bind((host, port)).await?;
    axum::serve(
        listener,
        router(token, opts).into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .await
}

/// `dbs_core::build_registry`, which scans `PATH` for connector
/// binaries. Under `cargo test` on Windows, `PATH` also carries this
/// crate's own build-output directory — where `cargo build --workspace`
/// leaves every real `dbs-connector-*` binary — so a test expecting a
/// small, known connector set would otherwise spawn and handshake with
/// all of them. Tests therefore skip that one directory, by filtering
/// the search list rather than mutating the process environment.
pub(crate) fn build_registry(
    cfg: &dbs_core::Config,
) -> (dbs_core::ConnectorRegistry, dbs_core::LoadReport) {
    #[cfg(not(test))]
    return dbs_core::build_registry(cfg);
    #[cfg(test)]
    {
        let own_output_dir = std::env::current_exe().ok().and_then(|exe| {
            exe.parent()
                .and_then(std::path::Path::parent)
                .map(std::path::Path::to_path_buf)
        });
        let mut dirs = dbs_core::connector_search_dirs(cfg);
        dirs.retain(|d| Some(d) != own_output_dir.as_ref());
        let mut registry = dbs_core::ConnectorRegistry::new();
        let candidates = dbs_core::scan_connector_candidates(&dirs);
        let overrides = dbs_core::override_map_from_config(&cfg.connectors);
        let report = registry
            .discover(&candidates, &overrides, dbs_core::DEFAULT_HANDSHAKE_TIMEOUT)
            .clone();
        (registry, report)
    }
}

#[cfg(test)]
mod tests;
