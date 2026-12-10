//! `dbs backup` command handlers.

use super::*;

/// A transient live status line for `dbs backup`, written to *stderr* so
/// it never pollutes the results table on stdout. Mirrors the
/// reference's `_ProgressRenderer` — minus its spinner and item-count
/// throttling, since [`ProgressSink`]'s doc-comment explains why only
/// `SourceStart`/`SourceDone` are emitted today: with nothing between
/// them to animate against, a static line is more honest than a fake
/// spinner over a value that never changes.
pub(super) struct ProgressRenderer {
    enabled: bool,
    dirty: AtomicBool,
}

impl ProgressRenderer {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            dirty: AtomicBool::new(false),
        }
    }

    fn draw(&self, ev: &ProgressEvent) {
        let pos = match (ev.source_index, ev.source_total) {
            (Some(i), Some(n)) => format!("[{i}/{n}] "),
            _ => String::new(),
        };
        eprint!("\r\x1b[K{pos}{} [{}] running\u{2026}", ev.source, ev.mode);
        let _ = std::io::stderr().flush();
        self.dirty.store(true, Ordering::Relaxed);
    }

    /// Wipes the line, if one is currently drawn. Safe to call more
    /// than once, and from the Ctrl+C handler thread.
    fn close(&self) {
        if self.dirty.swap(false, Ordering::Relaxed) {
            eprint!("\r\x1b[K");
            let _ = std::io::stderr().flush();
        }
    }
}

impl ProgressSink for ProgressRenderer {
    fn emit(&self, ev: &ProgressEvent) {
        if !self.enabled {
            return;
        }
        match ev.phase {
            ProgressPhase::SourceStart => self.draw(ev),
            ProgressPhase::SourceDone => self.close(),
            ProgressPhase::Item | ProgressPhase::Checkpoint | ProgressPhase::Sweep => {}
        }
    }
}

/// Routes Ctrl+C (SIGINT) into a graceful early stop, mirroring the
/// reference's `_install_stop_handler`. The first Ctrl+C cancels
/// `renderer`'s line and sets the returned [`CancelToken`] — for
/// `--all`, `BackupService::backup_all` stops starting new sources but
/// lets an in-flight one finish and commit; a second Ctrl+C aborts the
/// whole process immediately via `exit(130)` (matching the reference's
/// documented `KeyboardInterrupt`-on-second-signal behavior), since a
/// single in-flight connector call can't be interrupted mid-fetch
/// without the run/stream protocol (ADR-0001 steps 2-3, not yet
/// implemented — same gap [`ProgressSink`] documents).
pub(super) fn install_stop_handler(
    renderer: Arc<ProgressRenderer>,
    all_sources: bool,
) -> CancelToken {
    let cancel = CancelToken::new();
    let handler_cancel = cancel.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let result = ctrlc::set_handler(move || {
        if hits.fetch_add(1, Ordering::SeqCst) == 0 {
            handler_cancel.cancel();
            renderer.close();
            let msg = if all_sources {
                "\nStopping \u{2014} the current source will finish, then no more \
                 start (Ctrl+C again to abort now)."
            } else {
                "\nStopping the current backup (Ctrl+C again to abort now)."
            };
            eprintln!("{msg}");
        } else {
            renderer.close();
            eprintln!("\nAborted.");
            std::process::exit(130);
        }
    });
    if result.is_err() {
        eprintln!("warning: could not install a Ctrl+C handler");
    }
    cancel
}

/// Mirrors the reference's `backup` command. `--parallel`/`--only-due`
/// (#65/#66), the progress line + Ctrl+C handling (#67), and — as of
/// issue #157 — the actual connector run/stream bridge
/// ([`dbs_core::SubprocessRunner`]) are wired; see [`ProgressSink`]'s
/// doc-comment for the one honest gap that remains (per-item progress
/// needs a richer wire protocol than #157 added — only start/done are
/// reported today).
///
/// `build_registry()` (below) does real connector-candidate discovery
/// (`dbs_core::build_registry`, landed #160/#170) — it scans `PATH`
/// and any configured `connectors_dir` for installed connector
/// subprocess binaries, so a source's connector type is only reported
/// "not found" when the corresponding `dbs-connector-*` binary is
/// genuinely absent. All 14 built-in `dbs-connector-*` crates ship a
/// real subprocess binary (landed #164), so a normal build has
/// everything `build_registry()` needs to find.
#[allow(clippy::too_many_arguments)]
pub(super) fn cmd_backup(
    config_path: &Path,
    source: Option<String>,
    all_sources: bool,
    only_due: bool,
    parallel: Option<u32>,
    force_full: bool,
    reconcile: bool,
    dry_run: bool,
    limit: Option<u32>,
    progress: bool,
    no_progress: bool,
) -> i32 {
    if !all_sources && source.is_none() {
        eprintln!("Specify a SOURCE name or --all.");
        return CONFIG_ERROR_EXIT_CODE;
    }

    let cfg = match load_config(config_path) {
        Ok(cfg) => cfg,
        Err(e) => return report_config_error(&e),
    };
    let mut storage = match SqliteStorage::open(&cfg.database_location()) {
        Ok(s) => s,
        Err(e) => return report_config_error(&e),
    };
    if let Err(e) = storage.migrate() {
        return report_config_error(&e);
    }

    let registry = build_registry(&cfg);
    let runner = SubprocessRunner::new(&cfg);
    let mut service = BackupService::new(&mut storage, &cfg, &registry, &runner);

    let show_progress = if no_progress {
        false
    } else if progress {
        true
    } else {
        std::io::stderr().is_terminal()
    };
    let renderer = Arc::new(ProgressRenderer::new(show_progress));
    let cancel = install_stop_handler(Arc::clone(&renderer), all_sources);

    if all_sources {
        let opts = BackupAllOptions {
            only_due,
            continue_on_error: true,
            force_full,
            force_reconcile: reconcile,
            dry_run,
            limit,
            parallel,
            on_progress: Some(renderer.as_ref()),
            cancel: Some(cancel),
        };
        return match service.backup_all(&opts) {
            Ok(results) => {
                renderer.close();
                service.notify_results(&results);
                println!("Backup results:");
                for result in &results {
                    print_run(result);
                }
                exit_code(&results)
            }
            Err(e) => {
                renderer.close();
                report_config_error(&e)
            }
        };
    }

    let Some(name) = source else {
        eprintln!("error: a source name is required unless --all is given");
        return 2;
    };
    let opts = BackupSourceOptions {
        mode: "auto".to_string(),
        force_full,
        force_reconcile: reconcile,
        dry_run,
        limit,
        reap: true,
        cancel: Some(cancel),
        on_progress: Some(renderer.as_ref()),
    };

    match service.backup_source(&name, &opts) {
        Ok(result) => {
            renderer.close();
            service.notify_results(std::slice::from_ref(&result));
            println!("Backup results:");
            print_run(&result);
            exit_code(std::slice::from_ref(&result))
        }
        Err(DbsError::Run(BackupRunError::SourceLocked(e))) => {
            renderer.close();
            eprintln!("source already locked: {e}");
            2
        }
        Err(DbsError::Run(BackupRunError::UnknownSource(e))) => {
            renderer.close();
            eprintln!("unknown source: {e}");
            5
        }
        Err(e) => {
            renderer.close();
            report_config_error(&e)
        }
    }
}

pub(super) fn run_status_str(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Success => "success",
        RunStatus::Partial => "partial",
        RunStatus::Failed => "failed",
        RunStatus::Skipped => "skipped",
        RunStatus::Interrupted => "interrupted",
    }
}

/// Mirrors the reference's `_print_run` (colors dropped — no color
/// dependency added; a future issue can add one if desired).
pub(super) fn print_run(r: &RunResult) {
    let failed = if r.items_failed > 0 {
        format!(" !{}", r.items_failed)
    } else {
        String::new()
    };
    println!(
        "  {:<24} {:<11} [{}] +{} ~{} ={} x{} ^{}{failed} (fetched {}) {}",
        r.source,
        run_status_str(r.status),
        r.mode,
        r.created,
        r.updated,
        r.unchanged,
        r.deleted,
        r.undeleted,
        r.fetched,
        human_duration(r.duration_ms()),
    );
    if let Some(err) = &r.error {
        if err == "dry-run" {
            // Not a failure - the designed no-op of a `--dry-run` run
            // correctly not persisting anything (closes #282). Every
            // other skip reason (disabled source, VPN guard) still gets
            // the `error:` label - those genuinely mean the run didn't
            // happen when it otherwise would have.
            println!("      note: dry-run (nothing written)");
        } else {
            println!("      error: {err}");
        }
    }
    for w in &r.warnings {
        println!("      warning: {w}");
    }
}

/// Compact wall-clock duration, e.g. `"0.8s"`, `"55.0s"`, `"2m45s"`.
/// Mirrors the reference's `_human_duration` (minus its `None` case:
/// `RunResult::duration_ms` is always known here, never absent).
pub(super) fn human_duration(ms: i64) -> String {
    let secs = ms as f64 / 1000.0;
    if secs < 60.0 {
        format!("{secs:.1}s")
    } else {
        let total_secs = ms.max(0) / 1000;
        let minutes = total_secs / 60;
        let rem_secs = total_secs % 60;
        format!("{minutes}m{rem_secs:02}s")
    }
}

/// Mirrors the reference's `_exit_code`: warnings deliberately don't
/// change the exit code (a success-with-caveats run exiting non-zero
/// would be a permanent false alarm for cron).
pub(super) fn exit_code(results: &[RunResult]) -> i32 {
    if results.iter().any(|r| r.status == RunStatus::Failed) {
        3
    } else if results.iter().any(|r| r.status == RunStatus::Partial) {
        2
    } else {
        0
    }
}

#[cfg(test)]
mod progress_renderer_tests {
    //! `ProgressRenderer`'s drawn *text* can't be exercised through the
    //! compiled binary yet — every source the CLI can construct a
    //! registry for reports "connector not found" before `backup_source`
    //! ever reaches its `SourceStart` emission point (no
    //! connector-candidate discovery exists yet, #85-100), so there's no
    //! way to make a real `dbs backup` invocation draw a line to check
    //! against. These tests instead exercise the renderer's dirty-line
    //! state machine directly against synthetic events — the same
    //! `emit`/`draw`/`close` logic a real run would drive once a
    //! connector can succeed.

    use super::*;

    fn event(
        phase: ProgressPhase,
        source_index: Option<u32>,
        source_total: Option<u32>,
    ) -> ProgressEvent {
        ProgressEvent {
            phase,
            source: "a".to_string(),
            mode: "incremental".to_string(),
            fetched: 0,
            created: 0,
            updated: 0,
            unchanged: 0,
            deleted: 0,
            source_index,
            source_total,
            result: None,
            note: String::new(),
        }
    }

    #[test]
    fn a_disabled_renderer_never_becomes_dirty() {
        let renderer = ProgressRenderer::new(false);
        renderer.emit(&event(ProgressPhase::SourceStart, None, None));
        assert!(!renderer.dirty.load(Ordering::Relaxed));
    }

    #[test]
    fn source_start_marks_dirty_and_source_done_clears_it() {
        let renderer = ProgressRenderer::new(true);
        renderer.emit(&event(ProgressPhase::SourceStart, Some(1), Some(2)));
        assert!(renderer.dirty.load(Ordering::Relaxed));
        renderer.emit(&event(ProgressPhase::SourceDone, None, None));
        assert!(!renderer.dirty.load(Ordering::Relaxed));
    }

    #[test]
    fn close_is_idempotent_when_nothing_was_drawn() {
        let renderer = ProgressRenderer::new(true);
        renderer.close();
        renderer.close();
        assert!(!renderer.dirty.load(Ordering::Relaxed));
    }

    #[test]
    fn item_and_checkpoint_and_sweep_are_ignored() {
        let renderer = ProgressRenderer::new(true);
        for phase in [
            ProgressPhase::Item,
            ProgressPhase::Checkpoint,
            ProgressPhase::Sweep,
        ] {
            renderer.emit(&event(phase, None, None));
        }
        assert!(!renderer.dirty.load(Ordering::Relaxed));
    }
}
