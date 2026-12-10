//! `BackupService`-level orchestration — the UI-agnostic façade the CLI
//! and (eventually) a web tier both render over.
//!
//! Mirrors `src/dbs/core/service.py` in baileyrd/Daily-Backup-System
//! (pinned `@6cc6491`), a module `gap-analysis.md` missed entirely in
//! its original pass (same failure class as `export_profile.py` — found
//! only once something needed it). Landed: the crash-recovery reap-once
//! guarantee (#21), and — this issue (#46) — connector instantiation via
//! the plugin registry, VPN guard checks, run-mode selection,
//! `backup_source`/`backup_all` orchestration, and status/history
//! rendering.
//!
//! `reap_interrupted_runs()` must run *exactly once* per top-level
//! service call — once before a standalone `backup_source` (gated by
//! `BackupSourceOptions::reap`), or once up front in `backup_all`,
//! never once per source touched within that batch. The reference's
//! docstring is explicit about why: "a per-source reap inside a
//! parallel batch would flip a sibling's genuinely-running row" —
//! `backup --all --parallel N` has concurrent workers, and a mid-batch
//! reap could incorrectly interrupt a source whose run legitimately
//! started after the batch began but before that particular reap
//! call. `backup_all` reaps once itself, then calls `backup_source`
//! per source with `reap: false`, so the guarantee falls out of the
//! call graph rather than needing a shared "already reaped" flag.
//!
//! **The [`ConnectorRunner`] seam.** The reference's `backup_source`
//! hands off to `self.engine.run_source(rc, ctx, ...)`, which drives
//! the connector's actual fetch loop (spawn/handshake was #45; writing
//! a `RunContext` and reading a `FetchEvent` stream back — ADR-0001
//! steps 2-3 — was #157). `ConnectorRunner` is the injected seam the
//! reference's constructor-injected `engine` plays: `BackupService`
//! does every preflight step for real (registry lookup, source
//! registration, cursor/run-count load, mode selection, locking, run
//! bookkeeping) and calls out to a `&dyn ConnectorRunner` for the
//! actual fetch. [`crate::run_stream::SubprocessRunner`] (#157) is the
//! real, production `ConnectorRunner` — used everywhere in `dbs-cli`/
//! `dbs-web` today; [`UnimplementedRunner`] is test-only, and tests use
//! a scripted fake for the rest. This seam is a **deliberate
//! improvement** over the reference, not just a stopgap: unlike the
//! reference (an uncaught exception from `engine.run_source` skips
//! `finish_run` entirely, leaving the row `running` until the next
//! reap), `backup_source` here always calls `finish_run` exactly once,
//! translating a runner error into a `Failed` result instead.

use crate::config::Config;
use crate::models::RunStatus;
use crate::registry::ConnectorRegistry;
use crate::storage::Storage;

mod backup;
mod doctor;
mod export;
mod maintenance;
mod notify;
mod query;
mod runner;
mod schedule;
mod sources;
#[cfg(test)]
mod test_support;

pub use backup::{BackupAllOptions, BackupSourceOptions};
pub use runner::{ConnectorRunOutcome, ConnectorRunner, ProgressSink, UnimplementedRunner};

pub(super) fn run_status_str(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Success => "success",
        RunStatus::Partial => "partial",
        RunStatus::Failed => "failed",
        RunStatus::Skipped => "skipped",
        RunStatus::Interrupted => "interrupted",
    }
}

/// The UI-agnostic application core the CLI (and, eventually, a web
/// tier) both render over. See the module doc-comment for what this
/// issue covers and the [`ConnectorRunner`] seam it introduces.
pub struct BackupService<'a> {
    pub storage: &'a mut dyn Storage,
    pub config: &'a Config,
    pub registry: &'a ConnectorRegistry,
    pub runner: &'a dyn ConnectorRunner,
}

impl<'a> BackupService<'a> {
    pub fn new(
        storage: &'a mut dyn Storage,
        config: &'a Config,
        registry: &'a ConnectorRegistry,
        runner: &'a dyn ConnectorRunner,
    ) -> Self {
        Self {
            storage,
            config,
            registry,
            runner,
        }
    }
}
