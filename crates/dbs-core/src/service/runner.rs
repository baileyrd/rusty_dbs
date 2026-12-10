//! The `ConnectorRunner` and `ProgressSink` seams the service drives connectors and reports progress through.
use chrono::{DateTime, Utc};

use crate::cancel::CancelToken;
use crate::errors::{ConnectorError, DbsError};
use crate::models::{Cursor, ProgressEvent, RunStatus};
use crate::registry::RegisteredConnector;
use crate::storage::{BatchResult, Storage};

/// What a [`ConnectorRunner`] reports back from actually running a
/// connector's fetch — everything `BackupService` needs to call
/// `Storage::finish_run` and build the returned [`RunResult`].
#[derive(Debug, Clone, Default)]
pub struct ConnectorRunOutcome {
    pub status: RunStatus,
    pub stats: BatchResult,
    pub items_seen: u64,
    pub cursor_after: Option<Cursor>,
    pub error: Option<String>,
    pub warnings: Vec<String>,
}

/// Drives one connector's fetch given a resolved run — the seam that
/// stands in for the reference's `Engine.run_source`. [`crate::run_stream::SubprocessRunner`]
/// (issue #157) is the production implementation, driving ADR-0001's
/// run/stream protocol (steps 2-3) over the connector subprocess;
/// [`UnimplementedRunner`] is a stub for callers with no connector to
/// actually run, and tests use a scripted fake.
///
/// Takes `storage` directly (rather than a runner-held reference)
/// because a real implementation commits buffered items *during* the
/// run, at each checkpoint — mirroring the reference's `Engine`, which
/// holds its own `Storage` reference for exactly this reason.
///
/// `Send + Sync` so a single runner can be shared read-only across the
/// worker threads `backup --all --parallel N` spawns.
pub trait ConnectorRunner: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn run_connector(
        &self,
        storage: &mut dyn Storage,
        connector: &RegisteredConnector,
        run_id: i64,
        source_id: i64,
        source_name: &str,
        mode: &str,
        cursor: Option<&Cursor>,
        since: Option<DateTime<Utc>>,
        limit: Option<u32>,
        cancel: Option<&CancelToken>,
    ) -> Result<ConnectorRunOutcome, DbsError>;

    /// [`ConnectorRunner::run_connector`] plus a sink for mid-run
    /// progress: an implementation that streams can report each
    /// committed page as a [`ProgressPhase::Checkpoint`] event, so a long
    /// run visibly advances instead of sitting at "0 fetched" until it
    /// ends. The default ignores `progress`, so a runner that can't
    /// report mid-run progress needs no change.
    #[allow(clippy::too_many_arguments)]
    fn run_connector_with_progress(
        &self,
        storage: &mut dyn Storage,
        connector: &RegisteredConnector,
        run_id: i64,
        source_id: i64,
        source_name: &str,
        mode: &str,
        cursor: Option<&Cursor>,
        since: Option<DateTime<Utc>>,
        limit: Option<u32>,
        cancel: Option<&CancelToken>,
        progress: Option<&dyn ProgressSink>,
    ) -> Result<ConnectorRunOutcome, DbsError> {
        let _ = progress;
        self.run_connector(
            storage,
            connector,
            run_id,
            source_id,
            source_name,
            mode,
            cursor,
            since,
            limit,
            cancel,
        )
    }
}

/// Stub [`ConnectorRunner`] for callers with no connector subprocess to
/// actually run (e.g. a command that only needs `BackupService` for
/// something other than `backup_source`/`backup_all`) — every call
/// fails clearly (a `Failed` [`RunResult`] with an explanatory message)
/// instead of silently returning bogus data. [`crate::run_stream::SubprocessRunner`]
/// is the real implementation `dbs-cli`'s backup commands use.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnimplementedRunner;

impl ConnectorRunner for UnimplementedRunner {
    fn run_connector(
        &self,
        _storage: &mut dyn Storage,
        connector: &RegisteredConnector,
        _run_id: i64,
        _source_id: i64,
        _source_name: &str,
        _mode: &str,
        _cursor: Option<&Cursor>,
        _since: Option<DateTime<Utc>>,
        _limit: Option<u32>,
        _cancel: Option<&CancelToken>,
    ) -> Result<ConnectorRunOutcome, DbsError> {
        Err(DbsError::Connector(ConnectorError::Contract(format!(
            "this ConnectorRunner cannot run {:?} — use SubprocessRunner",
            connector.type_
        ))))
    }
}

/// Receiver for [`ProgressEvent`]s emitted during a backup run — the
/// seam a CLI live-progress line (or a future web tier) renders over.
/// Mirrors the reference's `ProgressCallback = Callable[[ProgressEvent],
/// None]`; a trait (rather than a bare `Fn` alias) so a stateful
/// renderer can implement it directly instead of closing over interior
/// mutability. `Sync` so one sink can be shared read-only across
/// `backup --all --parallel N` worker threads.
///
/// **What's emitted:** [`ProgressPhase::SourceStart`] and
/// [`ProgressPhase::SourceDone`] around every run, and, from a runner
/// that streams (`SubprocessRunner`), a [`ProgressPhase::Checkpoint`]
/// after each committed batch or page carrying running counts.
/// `Item`/`Sweep` stay reserved on the enum.
pub trait ProgressSink: Sync {
    fn emit(&self, event: &ProgressEvent);
}

impl<F: Fn(&ProgressEvent) + Sync> ProgressSink for F {
    fn emit(&self, event: &ProgressEvent) {
        self(event)
    }
}
