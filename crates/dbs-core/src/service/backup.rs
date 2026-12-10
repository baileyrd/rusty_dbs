//! Per-source and batch backup orchestration: `backup_source`, `backup_all` (sequential and parallel), and their option/progress types.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use chrono::{Duration as ChronoDuration, Utc};

use super::schedule::{choose_mode, vpn_guard_skip};
use super::{run_status_str, BackupService, ConnectorRunOutcome, ProgressSink};
use crate::cancel::CancelToken;
use crate::errors::{BackupRunError, ConnectorLoadError, DbsError};
use crate::models::{ProgressEvent, ProgressPhase, RunResult, RunStatus};
use crate::storage::{BatchResult, Storage};

/// Wraps an inner [`ProgressSink`] to fill in `source_index`/
/// `source_total` for `dbs backup --all` — mirrors the reference's
/// `_frame_progress`.
pub(super) struct FramedProgress<'a> {
    inner: &'a dyn ProgressSink,
    index: u32,
    total: u32,
}

impl ProgressSink for FramedProgress<'_> {
    fn emit(&self, event: &ProgressEvent) {
        let mut framed = event.clone();
        framed.source_index = Some(self.index);
        framed.source_total = Some(self.total);
        self.inner.emit(&framed);
    }
}

/// Wraps an inner [`ProgressSink`] with a lock so events from several
/// `--parallel` worker threads never interleave — mirrors the
/// reference's `threading.Lock`-guarded `safe_progress`.
pub(super) struct LockedProgress<'a> {
    inner: &'a dyn ProgressSink,
    lock: &'a Mutex<()>,
}

impl ProgressSink for LockedProgress<'_> {
    fn emit(&self, event: &ProgressEvent) {
        let _guard = crate::sync::lock(self.lock);
        self.inner.emit(event);
    }
}

/// Options for [`BackupService::backup_source`]. `mode` is one of
/// `"auto"` (default), `"incremental"`, `"reconcile"`, or `"full"`.
#[derive(Clone)]
pub struct BackupSourceOptions<'a> {
    pub mode: String,
    pub force_full: bool,
    pub force_reconcile: bool,
    pub dry_run: bool,
    pub limit: Option<u32>,
    /// Whether this call should itself reap interrupted runs — `false`
    /// when called from `backup_all`, which reaps once up front instead.
    pub reap: bool,
    /// Receives [`ProgressPhase::SourceStart`]/[`ProgressPhase::SourceDone`]
    /// for this source's run — see [`ProgressSink`] for what's emitted
    /// today and why.
    pub on_progress: Option<&'a dyn ProgressSink>,
    /// Checked by [`ConnectorRunner`] implementations between fetched
    /// items/lines — a cancelled token halts the connector at that
    /// boundary instead of waiting for it to finish on its own.
    /// `backup_all` deliberately leaves this `None` on the per-source
    /// options it builds ("in-flight sources still finish and commit",
    /// per [`BackupAllOptions::cancel`]'s doc); a plain `dbs backup NAME`
    /// invocation is free to wire its own Ctrl+C token through here.
    pub cancel: Option<CancelToken>,
}

impl<'a> Default for BackupSourceOptions<'a> {
    fn default() -> Self {
        Self {
            mode: "auto".to_string(),
            force_full: false,
            force_reconcile: false,
            dry_run: false,
            limit: None,
            reap: true,
            cancel: None,
            on_progress: None,
        }
    }
}

/// Options for [`BackupService::backup_all`], run in name-sorted order
/// (the reference preserves TOML declaration order via a Python dict;
/// this crate's `Config::sources` is a `HashMap`, so sorted-by-name is
/// the deterministic substitute).
#[derive(Clone)]
pub struct BackupAllOptions<'a> {
    /// Skip a source whose `schedule` cadence hasn't elapsed since its
    /// last run (see [`crate::service::BackupService`]'s private
    /// `is_due`/`next_due_at`, ported from the reference's
    /// `_is_due`/`_next_due_at`).
    pub only_due: bool,
    pub continue_on_error: bool,
    pub force_full: bool,
    pub force_reconcile: bool,
    pub dry_run: bool,
    pub limit: Option<u32>,
    /// Worker-pool size for concurrent source backups. `None` falls
    /// back to `Config::parallel`. A resolved value of `1` (or a
    /// single-source work-list, or `dry_run`) runs the plain
    /// sequential path — mirrors the reference's `parallel` param on
    /// `backup_all`.
    pub parallel: Option<u32>,
    /// Receives each source's [`ProgressEvent`]s, framed with
    /// `source_index`/`source_total` (see [`FramedProgress`]) and,
    /// on the parallel path, serialized so concurrent workers never
    /// interleave a delivery (see [`LockedProgress`]).
    pub on_progress: Option<&'a dyn ProgressSink>,
    /// Checked between sources: a cancelled token stops the batch
    /// from starting any source not already in flight (in-flight
    /// sources still finish and commit) — mirrors the reference's
    /// `backup_all(cancel=...)`. Ctrl+C in the CLI sets this.
    pub cancel: Option<CancelToken>,
}

impl<'a> Default for BackupAllOptions<'a> {
    fn default() -> Self {
        Self {
            only_due: false,
            continue_on_error: true,
            force_full: false,
            force_reconcile: false,
            dry_run: false,
            limit: None,
            parallel: None,
            on_progress: None,
            cancel: None,
        }
    }
}

impl<'a> BackupService<'a> {
    /// Backs up one source end to end: reap (if requested), source
    /// lookup, disabled/VPN-guard early exits, connector instantiation
    /// via the registry, cursor/run-count load, mode selection, run
    /// bookkeeping (`begin_run`/lock/`finish_run`), and handing off to
    /// [`ConnectorRunner`]. Mirrors the reference's `backup_source`.
    pub fn backup_source(
        &mut self,
        name: &str,
        opts: &BackupSourceOptions<'_>,
    ) -> Result<RunResult, DbsError> {
        if opts.reap {
            self.storage.reap_interrupted_runs()?;
        }
        let sc = self
            .config
            .sources
            .get(name)
            .ok_or_else(|| DbsError::Run(BackupRunError::UnknownSource(name.to_string())))?
            .clone();
        let now = Utc::now();
        if !sc.enabled {
            return Ok(RunResult::skipped(name, now, "source disabled"));
        }

        if let Some(skip) = vpn_guard_skip(self.config, name, &sc, now) {
            return Ok(skip);
        }

        let rc = self
            .registry
            .get(&sc.type_)
            .cloned()
            .ok_or_else(|| DbsError::Load(ConnectorLoadError::NotFound(sc.type_.clone())))?;

        let config_json = serde_json::to_string(&sc.options)
            .map_err(|e| DbsError::Config(format!("failed to encode source options: {e}")))?;
        let source = self.storage.upsert_source(
            name,
            &sc.type_,
            &rc.plugin_id,
            &config_json,
            rc.handshake.schema_version,
        )?;
        let (cursor, watermark) = self.storage.load_cursor(source.id)?;
        let run_count = self.storage.get_run_count(source.id)?;
        let chosen_mode = choose_mode(
            &opts.mode,
            opts.force_full,
            opts.force_reconcile,
            cursor.as_ref(),
            run_count,
            sc.reconcile_every_runs,
            &rc.handshake.capabilities,
        );

        if opts.dry_run {
            return Ok(RunResult {
                mode: chosen_mode,
                ..RunResult::skipped(name, now, "dry-run")
            });
        }

        let cursor_before = cursor
            .as_ref()
            .map(|c| serde_json::to_string(&c.value))
            .transpose()
            .map_err(|e| DbsError::Config(format!("failed to encode cursor: {e}")))?;
        let run_id = self.storage.begin_run(
            source.id,
            &rc.plugin_id,
            &chosen_mode,
            cursor_before.as_deref(),
        )?;
        if !self.storage.acquire_lock(source.id, run_id)? {
            self.storage.finish_run(
                run_id,
                run_status_str(RunStatus::Skipped),
                &BatchResult::default(),
                0,
                cursor_before.as_deref(),
                Some("source locked"),
                &[],
            )?;
            return Err(DbsError::Run(BackupRunError::SourceLocked(
                name.to_string(),
            )));
        }

        if let Some(sink) = opts.on_progress {
            sink.emit(&ProgressEvent {
                phase: ProgressPhase::SourceStart,
                source: name.to_string(),
                mode: chosen_mode.clone(),
                fetched: 0,
                created: 0,
                updated: 0,
                unchanged: 0,
                deleted: 0,
                source_index: None,
                source_total: None,
                result: None,
                note: String::new(),
            });
        }

        let since = watermark
            .map(|w| w - ChronoDuration::seconds(self.config.default_overlap_seconds as i64));
        let runner = self.runner;
        let storage: &mut dyn Storage = self.storage;
        let outcome = runner.run_connector_with_progress(
            storage,
            &rc,
            run_id,
            source.id,
            name,
            &chosen_mode,
            cursor.as_ref(),
            since,
            opts.limit,
            opts.cancel.as_ref(),
            opts.on_progress,
        );
        let finished_at = Utc::now();

        // Each cleanup step is best-effort and independent, mirroring
        // the reference's `finally` block — one failure can't mask the
        // others or the run result.
        let _ = self.storage.release_lock(source.id);
        let _ = self.storage.increment_run_count(source.id);

        let outcome = outcome.unwrap_or_else(|e| ConnectorRunOutcome {
            status: RunStatus::Failed,
            error: Some(e.to_string()),
            ..ConnectorRunOutcome::default()
        });
        let cursor_after_json = outcome
            .cursor_after
            .as_ref()
            .map(|c| serde_json::to_string(&c.value))
            .transpose()
            .map_err(|e| DbsError::Config(format!("failed to encode cursor: {e}")))?;
        self.storage.finish_run(
            run_id,
            run_status_str(outcome.status),
            &outcome.stats,
            outcome.items_seen,
            cursor_after_json.as_deref(),
            outcome.error.as_deref(),
            &outcome.warnings,
        )?;

        let result = RunResult {
            source: name.to_string(),
            status: outcome.status,
            started_at: now,
            finished_at,
            mode: chosen_mode,
            run_id: Some(run_id),
            fetched: outcome.items_seen,
            created: outcome.stats.created,
            updated: outcome.stats.updated,
            unchanged: outcome.stats.unchanged,
            deleted: outcome.stats.deleted,
            undeleted: outcome.stats.undeleted,
            revisions: outcome.stats.revisions,
            items_failed: 0,
            error: outcome.error,
            warnings: outcome.warnings,
        };

        if let Some(sink) = opts.on_progress {
            sink.emit(&ProgressEvent {
                phase: ProgressPhase::SourceDone,
                source: result.source.clone(),
                mode: result.mode.clone(),
                fetched: result.fetched,
                created: result.created,
                updated: result.updated,
                unchanged: result.unchanged,
                deleted: result.deleted,
                source_index: None,
                source_total: None,
                result: Some(result.clone()),
                note: String::new(),
            });
        }

        Ok(result)
    }

    /// Backs up every enabled source, in name-sorted order — sequentially,
    /// or on a bounded worker pool when `--parallel N` resolves above 1
    /// (see [`Self::backup_all_parallel`]). Reaps once, up front, while no
    /// run of ours is live yet — a per-source reap mid-batch would flip a
    /// sibling's genuinely-running row.
    ///
    /// `opts.cancel`, if set, is checked before each source starts (the
    /// sequential path) or before each dequeue (the parallel path): a
    /// source already in flight always finishes and commits, but no new
    /// one starts once cancelled — the CLI's Ctrl+C handling (#67) sets
    /// this. `opts.on_progress` receives `SourceStart`/`SourceDone` for
    /// each source, framed with `source_index`/`source_total`.
    pub fn backup_all(&mut self, opts: &BackupAllOptions<'_>) -> Result<Vec<RunResult>, DbsError> {
        self.storage.reap_interrupted_runs()?;

        let mut names: Vec<String> = self
            .config
            .sources
            .iter()
            .filter(|(_, sc)| sc.enabled)
            .map(|(n, _)| n.clone())
            .collect();
        names.sort();

        if opts.only_due {
            let now = Utc::now();
            let mut due = Vec::with_capacity(names.len());
            for name in names {
                if self.source_is_due(&name, now)? {
                    due.push(name);
                }
            }
            names = due;
        }

        let per_source = BackupSourceOptions {
            mode: "auto".to_string(),
            force_full: opts.force_full,
            force_reconcile: opts.force_reconcile,
            dry_run: opts.dry_run,
            limit: opts.limit,
            reap: false,
            // Deliberately not `opts.cancel`: between-source cancellation
            // (checked above and in `backup_all_parallel`'s worker loop)
            // already stops the batch from *starting* new sources — a
            // source already in flight finishes and commits rather than
            // being cut off mid-run. See `BackupSourceOptions::cancel`'s
            // doc.
            cancel: None,
            on_progress: None,
        };

        let requested_workers = opts.parallel.unwrap_or(self.config.parallel).max(1);
        // A dry-run only resolves each source's chosen mode — no connector
        // runs, so there is nothing to parallelize; keep it on the simple
        // sequential path (which threads dry_run through to backup_source).
        if requested_workers > 1 && names.len() > 1 && !opts.dry_run {
            let workers = (requested_workers as usize).min(names.len());
            if let Some(outcome) = self.backup_all_parallel(
                &names,
                workers,
                &per_source,
                opts.continue_on_error,
                opts.on_progress,
                opts.cancel.clone(),
            ) {
                return outcome;
            }
            // Storage can't provide worker connections (e.g. an in-memory
            // database) — fall through to the sequential path below.
        }

        let total = names.len() as u32;
        let mut results = Vec::with_capacity(names.len());
        for (i, name) in names.iter().enumerate() {
            if opts.cancel.as_ref().is_some_and(CancelToken::cancelled) {
                break;
            }
            let framed = opts.on_progress.map(|sink| FramedProgress {
                inner: sink,
                index: i as u32 + 1,
                total,
            });
            let mut source_opts = per_source.clone();
            source_opts.on_progress = framed.as_ref().map(|f| f as &dyn ProgressSink);
            match self.backup_source(name, &source_opts) {
                Ok(r) => results.push(r),
                Err(e) => {
                    if !opts.continue_on_error {
                        return Err(e);
                    }
                    results.push(RunResult::failed(name, Utc::now(), e.to_string()));
                }
            }
        }
        Ok(results)
    }

    /// Runs `names` on a bounded thread pool (`--parallel N`), one
    /// [`BackupSourceOptions`] shared across all of them. Returns `None`
    /// when the storage backend can't provide `workers` independent
    /// connections (e.g. an in-memory database) — the caller falls back
    /// to the sequential path.
    ///
    /// **Sync-threadpool decision (issue #66):** this crate already
    /// chose `reqwest::blocking` over `tokio` for the HTTP client
    /// (#22); a worker pool built on plain `std::thread::scope` keeps
    /// that same synchronous model rather than pulling in an async
    /// runtime (or `rayon`) for this one feature. Each worker thread
    /// gets its own [`Storage::spawn`] connection — SQLite's WAL mode
    /// plus `busy_timeout` arbitrate the single writer slot, and the
    /// existing per-source lock table (`acquire_lock`) still prevents
    /// double-running a source — so nothing but the read-only
    /// `Config`/`ConnectorRegistry`/`ConnectorRunner` references cross
    /// a thread boundary; `self.storage` (this call's own connection)
    /// is never touched by a worker. Work is pulled from a shared
    /// queue (rather than statically chunked) so a fast source doesn't
    /// leave its worker idle while a slow one is still running
    /// elsewhere. Per-source failures are isolated exactly as in the
    /// sequential path: `continue_on_error` turns them into a `Failed`
    /// [`RunResult`] instead of aborting the batch; when it's `false`,
    /// the first error stops new work from being dequeued (sources
    /// already in flight still finish) and is returned as `Err`. A
    /// cancelled `cancel` token has the same "stop dequeuing, let
    /// in-flight work finish" effect. `on_progress`, if set, is framed
    /// per source (`source_index`/`source_total`) and lock-serialized
    /// so concurrent workers' deliveries never interleave.
    #[allow(clippy::too_many_arguments)]
    fn backup_all_parallel(
        &self,
        names: &[String],
        workers: usize,
        per_source: &BackupSourceOptions<'_>,
        continue_on_error: bool,
        on_progress: Option<&dyn ProgressSink>,
        cancel: Option<CancelToken>,
    ) -> Option<Result<Vec<RunResult>, DbsError>> {
        let mut worker_storages: Vec<Box<dyn Storage>> = Vec::with_capacity(workers);
        for _ in 0..workers {
            worker_storages.push(self.storage.spawn()?);
        }

        let config = self.config;
        let registry = self.registry;
        let runner = self.runner;
        let total = names.len() as u32;
        let queue: Mutex<VecDeque<(usize, String)>> =
            Mutex::new(names.iter().cloned().enumerate().collect());
        let results: Mutex<Vec<Option<RunResult>>> = Mutex::new(vec![None; names.len()]);
        let first_error: Mutex<Option<DbsError>> = Mutex::new(None);
        let stop = AtomicBool::new(false);
        let progress_lock: Mutex<()> = Mutex::new(());

        std::thread::scope(|scope| {
            for mut storage in worker_storages {
                let queue = &queue;
                let results = &results;
                let first_error = &first_error;
                let stop = &stop;
                let progress_lock = &progress_lock;
                let cancel = cancel.clone();
                scope.spawn(move || {
                    loop {
                        if stop.load(Ordering::Relaxed)
                            || cancel.as_ref().is_some_and(CancelToken::cancelled)
                        {
                            break;
                        }
                        let next = crate::sync::lock(queue).pop_front();
                        let (idx, name) = match next {
                            Some(v) => v,
                            None => break,
                        };
                        let locked = on_progress.map(|sink| LockedProgress {
                            inner: sink,
                            lock: progress_lock,
                        });
                        let framed = locked.as_ref().map(|l| FramedProgress {
                            inner: l as &dyn ProgressSink,
                            index: idx as u32 + 1,
                            total,
                        });
                        let mut source_opts = per_source.clone();
                        source_opts.on_progress = framed.as_ref().map(|f| f as &dyn ProgressSink);

                        let mut svc =
                            BackupService::new(storage.as_mut(), config, registry, runner);
                        match svc.backup_source(&name, &source_opts) {
                            Ok(r) => crate::sync::lock(results)[idx] = Some(r),
                            Err(e) => {
                                if continue_on_error {
                                    let now = Utc::now();
                                    crate::sync::lock(results)[idx] =
                                        Some(RunResult::failed(&name, now, e.to_string()));
                                } else {
                                    stop.store(true, Ordering::Relaxed);
                                    let mut first_error = crate::sync::lock(first_error);
                                    if first_error.is_none() {
                                        *first_error = Some(e);
                                    }
                                }
                            }
                        }
                    }
                    storage.close();
                });
            }
        });

        if let Some(e) = first_error
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            return Some(Err(e));
        }
        Some(Ok(results
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .into_iter()
            .flatten()
            .collect()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use std::sync::Mutex;

    use crate::cancel::CancelToken;

    use crate::errors::{BackupRunError, DbsError};

    use crate::models::{ProgressEvent, ProgressPhase, RunStatus};

    use crate::registry::ConnectorRegistry;

    use crate::service::test_support::*;
    use crate::service::{BackupAllOptions, BackupService, BackupSourceOptions, ProgressSink};

    use crate::storage::{BatchResult, Storage};

    #[test]
    fn backup_source_errors_for_an_unknown_source() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let err = service
            .backup_source("missing", &BackupSourceOptions::default())
            .unwrap_err();
        assert!(matches!(
            err,
            DbsError::Run(BackupRunError::UnknownSource(_))
        ));
    }

    #[test]
    fn backup_source_skips_a_disabled_source() {
        let mut sc = test_source_config("a", "raindrop");
        sc.enabled = false;
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), sc);
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let result = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();
        assert_eq!(result.status, RunStatus::Skipped);
        assert_eq!(result.error.as_deref(), Some("source disabled"));
    }

    #[test]
    fn backup_source_skips_a_vpn_guarded_source() {
        let mut sc = test_source_config("a", "raindrop");
        sc.requires_vpn = true;
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), sc);
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let result = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();
        assert_eq!(result.status, RunStatus::Skipped);
        assert!(result.error.unwrap().contains("requires_vpn"));
    }

    #[test]
    fn backup_source_errors_when_connector_type_is_unregistered() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let err = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap_err();
        assert!(matches!(
            err,
            DbsError::Load(crate::errors::ConnectorLoadError::NotFound(_))
        ));
    }

    #[test]
    fn backup_source_dry_run_never_begins_a_real_run() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let opts = BackupSourceOptions {
            dry_run: true,
            ..BackupSourceOptions::default()
        };
        let result = service.backup_source("a", &opts).unwrap();
        assert_eq!(result.status, RunStatus::Skipped);
        assert_eq!(result.error.as_deref(), Some("dry-run"));
        assert_eq!(result.mode, "full"); // first-ever run, full enumeration supported
    }

    #[derive(Default)]
    struct CollectingSink {
        events: Mutex<Vec<ProgressEvent>>,
    }

    impl CollectingSink {
        fn events(&self) -> Vec<ProgressEvent> {
            crate::sync::lock(&self.events).clone()
        }
    }

    impl ProgressSink for CollectingSink {
        fn emit(&self, event: &ProgressEvent) {
            crate::sync::lock(&self.events).push(event.clone());
        }
    }

    /// Forwards to `inner`, then cancels `cancel` the moment a
    /// `SourceDone` event is seen — how the cancellation tests below
    /// simulate Ctrl+C landing right after one source finishes.
    struct CancelAfterSourceDone<'a> {
        inner: &'a CollectingSink,
        cancel: CancelToken,
    }

    impl ProgressSink for CancelAfterSourceDone<'_> {
        fn emit(&self, event: &ProgressEvent) {
            self.inner.emit(event);
            if event.phase == ProgressPhase::SourceDone {
                self.cancel.cancel();
            }
        }
    }

    #[test]
    fn backup_source_emits_source_start_then_source_done() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 3);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sink = CollectingSink::default();
        let opts = BackupSourceOptions {
            on_progress: Some(&sink),
            ..BackupSourceOptions::default()
        };
        let result = service.backup_source("a", &opts).unwrap();

        let events = sink.events();
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].phase, ProgressPhase::SourceStart);
        assert_eq!(events[0].source, "a");
        assert!(events[0].result.is_none());
        assert_eq!(events[1].phase, ProgressPhase::SourceDone);
        assert_eq!(events[1].fetched, 3);
        assert_eq!(events[1].result.as_ref().unwrap().status, result.status);
    }

    #[test]
    fn backup_source_emits_no_progress_for_a_disabled_source() {
        // Nothing is actually dispatched for a disabled source (it returns
        // before the registry lookup), so there's no SourceStart/SourceDone
        // to report — an honest silence, not a missed event.
        let mut sources = HashMap::new();
        let mut disabled = test_source_config("a", "raindrop");
        disabled.enabled = false;
        sources.insert("a".to_string(), disabled);
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sink = CollectingSink::default();
        let opts = BackupSourceOptions {
            on_progress: Some(&sink),
            ..BackupSourceOptions::default()
        };
        service.backup_source("a", &opts).unwrap();
        assert!(sink.events().is_empty());
    }

    #[test]
    fn backup_all_frames_progress_events_with_source_index_and_total() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sink = CollectingSink::default();
        let opts = BackupAllOptions {
            on_progress: Some(&sink),
            ..BackupAllOptions::default()
        };
        service.backup_all(&opts).unwrap();

        let starts: Vec<_> = sink
            .events()
            .into_iter()
            .filter(|e| e.phase == ProgressPhase::SourceStart)
            .collect();
        assert_eq!(starts.len(), 2, "{starts:?}");
        // Sources run in name-sorted order: "a" then "b".
        assert_eq!(starts[0].source, "a");
        assert_eq!(starts[0].source_index, Some(1));
        assert_eq!(starts[0].source_total, Some(2));
        assert_eq!(starts[1].source, "b");
        assert_eq!(starts[1].source_index, Some(2));
        assert_eq!(starts[1].source_total, Some(2));
    }

    #[test]
    fn backup_all_cancel_token_stops_before_the_next_source() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        sources.insert("c".to_string(), test_source_config("c", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sink = CollectingSink::default();
        let cancel = CancelToken::new();
        let cancelling_sink = CancelAfterSourceDone {
            inner: &sink,
            cancel: cancel.clone(),
        };
        let opts = BackupAllOptions {
            on_progress: Some(&cancelling_sink),
            cancel: Some(cancel),
            ..BackupAllOptions::default()
        };
        // "a" sorts first: it runs and its SourceDone cancels the token
        // before "b" can start.
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(results[0].source, "a");
    }

    #[test]
    fn backup_all_without_cancel_runs_every_source_as_usual() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let results = service.backup_all(&BackupAllOptions::default()).unwrap();
        assert_eq!(results.len(), 2);
    }

    /// `backup_all` reaps exactly once per call, up front — never once
    /// per source touched within the batch (a per-source reap inside a
    /// batch could flip a sibling's genuinely-running row). See the
    /// module doc-comment.
    #[test]
    fn backup_all_reaps_exactly_once_across_multiple_sources() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        sources.insert("c".to_string(), test_source_config("c", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let results = service.backup_all(&BackupAllOptions::default()).unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(storage.reap_calls, 1);
    }

    #[test]
    fn backup_all_parallel_cancel_token_stops_dequeuing_new_work() {
        // A real, file-backed SqliteStorage — the only kind Storage::spawn
        // can serve workers from — with a single worker so cancellation
        // timing is deterministic: "a" (name-sorted first) runs, its
        // SourceDone cancels the token, and no further source starts.
        // Every started run still reaches finish_run (backup_source's own
        // invariant), so storage is left consistent, not half-committed.
        let db_path = parallel_test_db_path("cancel");
        std::fs::remove_file(&db_path).ok();
        let mut storage =
            crate::storage::sqlite_storage::SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
        storage.migrate().unwrap();

        let mut sources = HashMap::new();
        for name in ["a", "b", "c", "d"] {
            sources.insert(name.to_string(), test_source_config(name, "raindrop"));
        }
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sink = CollectingSink::default();
        let cancel = CancelToken::new();
        let cancelling_sink = CancelAfterSourceDone {
            inner: &sink,
            cancel: cancel.clone(),
        };
        let opts = BackupAllOptions {
            parallel: Some(1),
            on_progress: Some(&cancelling_sink),
            cancel: Some(cancel),
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(results[0].source, "a");

        // Storage consistency: the one run that did start reached a
        // terminal status, not left dangling as "running".
        let source = storage.get_source("a").unwrap().unwrap();
        let recent = storage.recent_runs(Some(source.id), 1).unwrap();
        let status = recent[0].get("status").and_then(|v| v.as_str()).unwrap();
        assert_ne!(status, "running");

        storage.close();
        std::fs::remove_file(&db_path).ok();
    }

    #[test]
    fn backup_source_happy_path_registers_source_and_finishes_the_run() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let stats = BatchResult {
            created: 3,
            ..Default::default()
        };
        let runner = ScriptedRunner::success(stats, 3);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let result = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();
        assert_eq!(result.status, RunStatus::Success);
        assert_eq!(result.created, 3);
        assert_eq!(result.fetched, 3);
        assert!(result.run_id.is_some());

        // The source was actually registered and the run recorded.
        assert!(service.storage.get_source("a").unwrap().is_some());
        let history = service.history(Some("a"), 10).unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0]["status"], serde_json::Value::from("success"));
    }

    #[test]
    fn backup_source_turns_a_runner_error_into_a_failed_result_and_still_finishes_the_run() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::failing("upstream is down");
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let result = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();
        assert_eq!(result.status, RunStatus::Failed);
        assert!(result.error.unwrap().contains("upstream is down"));

        let history = service.history(Some("a"), 10).unwrap();
        assert_eq!(history[0]["status"], serde_json::Value::from("failed"));
    }

    #[test]
    fn backup_source_reports_source_locked_when_already_locked() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        // First call registers the source and releases its lock at the end.
        service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();
        let source_id = service.storage.get_source("a").unwrap().unwrap().id;
        // Simulate a concurrent holder.
        assert!(service.storage.acquire_lock(source_id, 999).unwrap());
        let err = service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap_err();
        assert!(matches!(
            err,
            DbsError::Run(BackupRunError::SourceLocked(_))
        ));
    }

    #[test]
    fn backup_all_skips_disabled_sources_and_batches_the_rest() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        let mut disabled = test_source_config("c", "raindrop");
        disabled.enabled = false;
        sources.insert("c".to_string(), disabled);

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let results = service.backup_all(&BackupAllOptions::default()).unwrap();
        assert_eq!(results.len(), 2);
        let mut names: Vec<&str> = results.iter().map(|r| r.source.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["a", "b"]);
        assert!(results.iter().all(|r| r.status == RunStatus::Success));
    }

    #[test]
    fn backup_all_continue_on_error_isolates_one_sources_failure() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        // "b" has no registered connector, so backup_source errors for it.
        sources.insert("b".to_string(), test_source_config("b", "unregistered"));

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let results = service.backup_all(&BackupAllOptions::default()).unwrap();
        assert_eq!(results.len(), 2);
        let b_result = results.iter().find(|r| r.source == "b").unwrap();
        assert_eq!(b_result.status, RunStatus::Failed);
        let a_result = results.iter().find(|r| r.source == "a").unwrap();
        assert_eq!(a_result.status, RunStatus::Success);
    }

    #[test]
    fn backup_all_without_continue_on_error_aborts_on_first_failure() {
        let mut sources = HashMap::new();
        sources.insert("b".to_string(), test_source_config("b", "unregistered"));
        sources.insert("c".to_string(), test_source_config("c", "raindrop"));

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            continue_on_error: false,
            ..BackupAllOptions::default()
        };
        // "b" sorts before "c", so it fails first and aborts the batch.
        let err = service.backup_all(&opts).unwrap_err();
        assert!(matches!(
            err,
            DbsError::Load(crate::errors::ConnectorLoadError::NotFound(_))
        ));
    }

    #[test]
    fn backup_all_only_due_includes_every_never_run_source() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            only_due: true,
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        let mut names: Vec<&str> = results.iter().map(|r| r.source.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[test]
    fn backup_all_only_due_with_no_enabled_sources_returns_empty() {
        let mut sources = HashMap::new();
        let mut disabled = test_source_config("a", "raindrop");
        disabled.enabled = false;
        sources.insert("a".to_string(), disabled);

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            only_due: true,
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn backup_all_parallel_falls_back_to_sequential_when_storage_cannot_spawn() {
        // FakeStorage doesn't override `spawn` (defaults to `None`, like
        // an in-memory SQLite database), so a `parallel` request above 1
        // must still produce correct results via the sequential fallback.
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            parallel: Some(4),
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.status == RunStatus::Success));
    }

    #[test]
    fn backup_all_parallel_of_one_is_equivalent_to_sequential() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));

        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            parallel: Some(1),
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.status == RunStatus::Success));
    }

    fn parallel_test_db_path(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "dbs-core-backup-all-parallel-{label}-{}.sqlite3",
            std::process::id()
        ))
    }

    #[test]
    fn backup_all_parallel_runs_multiple_sources_concurrently() {
        // A real, file-backed SqliteStorage — the only kind `spawn()`
        // returns `Some` for — actually exercises the thread pool
        // instead of the sequential fallback every other test here
        // takes via FakeStorage.
        let db_path = parallel_test_db_path("multi");
        std::fs::remove_file(&db_path).ok();
        let mut storage =
            crate::storage::sqlite_storage::SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
        storage.migrate().unwrap();

        let mut sources = HashMap::new();
        for name in ["a", "b", "c", "d"] {
            sources.insert(name.to_string(), test_source_config(name, "raindrop"));
        }
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            parallel: Some(4),
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 4);
        assert!(results.iter().all(|r| r.status == RunStatus::Success));
        let mut names: Vec<&str> = results.iter().map(|r| r.source.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["a", "b", "c", "d"]);

        storage.close();
        std::fs::remove_file(&db_path).ok();
    }

    #[test]
    fn backup_all_parallel_continue_on_error_isolates_one_sources_failure() {
        let db_path = parallel_test_db_path("isolate-failure");
        std::fs::remove_file(&db_path).ok();
        let mut storage =
            crate::storage::sqlite_storage::SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
        storage.migrate().unwrap();

        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        // "b" has no registered connector, so backup_source errors for it.
        sources.insert("b".to_string(), test_source_config("b", "unregistered"));
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 1);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let opts = BackupAllOptions {
            parallel: Some(2),
            ..BackupAllOptions::default()
        };
        let results = service.backup_all(&opts).unwrap();
        assert_eq!(results.len(), 2);
        let b_result = results.iter().find(|r| r.source == "b").unwrap();
        assert_eq!(b_result.status, RunStatus::Failed);
        let a_result = results.iter().find(|r| r.source == "a").unwrap();
        assert_eq!(a_result.status, RunStatus::Success);

        storage.close();
        std::fs::remove_file(&db_path).ok();
    }
}
