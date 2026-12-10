//! `dbs ops` command handlers.

use super::*;

/// Mirrors the reference's `verify` command: `--archive PATH` checks
/// an exported bundle's per-entry sha256 checksums
/// ([`dbs_core::verify_archive`]); otherwise checks the database and
/// per-source state (`BackupService::verify`). Exit 3 (not 4 — that's
/// reserved for a config/setup problem) when either check finds real
/// issues, matching the reference's `typer.Exit(3)`.
pub(super) fn cmd_verify(
    config_path: &Path,
    source: Option<String>,
    archive: Option<PathBuf>,
) -> i32 {
    if let Some(archive_path) = archive {
        let report = match dbs_core::verify_archive(&archive_path) {
            Ok(r) => r,
            Err(e) => return report_config_error(&e),
        };
        if !report.has_checksums {
            eprintln!(
                "Bundle has no checksums (written by an older dbs) \u{2014} nothing to verify."
            );
            return 0;
        }
        if report.issues.is_empty() {
            println!(
                "OK \u{2014} {} entr{} verified.",
                report.verified,
                if report.verified == 1 { "y" } else { "ies" }
            );
            return 0;
        }
        println!("Integrity issues found:");
        for issue in &report.issues {
            println!("  {issue}");
        }
        return 3;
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
    let service = BackupService::new(&mut storage, &cfg, &registry, &runner);

    let report = match service.verify(source.as_deref()) {
        Ok(r) => r,
        Err(e) => return report_config_error(&e),
    };
    if report.ok {
        println!("OK \u{2014} no issues found.");
        return 0;
    }
    println!("Issues found:");
    for issue in &report.issues {
        println!("  [{}] {}: {}", issue.kind, issue.source, issue.detail);
    }
    3
}

/// Mirrors the reference's `restore` command: replays an archive .zip
/// (`dbs export --format archive`) or a raw-payload .ndjson export
/// back into the database via `BackupService::restore`. Idempotent —
/// re-restoring the same bundle classifies every row as unchanged.
pub(super) fn cmd_restore(config_path: &Path, path: &Path, dry_run: bool, json_out: bool) -> i32 {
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

    let secret_store = load_env_secret_store(config_path);
    let report = match service.restore(path, dry_run, Some(&secret_store)) {
        Ok(r) => r,
        Err(e) => return report_config_error(&e),
    };

    if json_out {
        match serde_json::to_string_pretty(&report) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("failed to encode restore report as JSON: {e}");
                return CONFIG_ERROR_EXIT_CODE;
            }
        }
        return 0;
    }
    let verb = if report.dry_run {
        "Would restore"
    } else {
        "Restored"
    };
    println!(
        "{verb} {} item(s) across {} source(s): {}",
        report.fetched,
        report.sources.len(),
        if report.sources.is_empty() {
            "-".to_string()
        } else {
            report.sources.join(", ")
        }
    );
    if !report.dry_run {
        println!(
            "  +{} created  ~{} updated  ={} unchanged  x{} deleted",
            report.created, report.updated, report.unchanged, report.deleted
        );
    }
    for w in &report.warnings {
        println!("  warning: {w}");
    }
    0
}

/// Mirrors the reference's `maintain` command: flushes the WAL,
/// refreshes planner statistics, and optionally compacts (`--vacuum`)
/// and snapshots (`--snapshot PATH`) the database via
/// `BackupService::maintain`.
pub(super) fn cmd_maintain(
    config_path: &Path,
    vacuum: bool,
    snapshot: Option<PathBuf>,
    json_out: bool,
) -> i32 {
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

    let report = match service.maintain(vacuum, snapshot.as_deref()) {
        Ok(r) => r,
        Err(e) => return report_config_error(&e),
    };

    if json_out {
        match serde_json::to_string_pretty(&report) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("failed to encode maintenance report as JSON: {e}");
                return CONFIG_ERROR_EXIT_CODE;
            }
        }
        return 0;
    }
    println!("Database: {}", report.database);
    println!(
        "  WAL checkpoint: {}",
        if report.wal_checkpointed {
            "ok"
        } else {
            "blocked/none"
        }
    );
    println!("  planner stats:  refreshed");
    if report.revisions_pruned > 0 {
        println!(
            "  revisions:      pruned {} old row(s)",
            report.revisions_pruned
        );
    }
    if report.vacuumed {
        println!(
            "  vacuum:         done ({} -> {} bytes)",
            report.size_before, report.size_after
        );
    } else {
        println!(
            "  vacuum:         skipped ({} bytes; --vacuum to compact)",
            report.size_after
        );
    }
    if let (Some(path), Some(bytes)) = (&report.snapshot_path, report.snapshot_bytes) {
        println!("  snapshot:       {path} ({bytes} bytes)");
    }
    0
}

/// Mirrors the reference's `doctor` command. See
/// `BackupService::doctor`'s doc-comment for the two check categories
/// (Pydantic option/dependency validation, yt-dlp version) this port's
/// architecture has no equivalent for.
pub(super) fn cmd_doctor(config_path: &Path, json_out: bool) -> i32 {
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
    let service = BackupService::new(&mut storage, &cfg, &registry, &runner);

    let secret_store = load_env_secret_store(config_path);
    let checks = service.doctor(Some(&secret_store));

    if json_out {
        match serde_json::to_string_pretty(&checks) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("failed to encode doctor checks as JSON: {e}");
                return CONFIG_ERROR_EXIT_CODE;
            }
        }
    } else {
        for c in &checks {
            println!("  [{:^4}] {}: {}", c.status, c.name, c.detail);
        }
    }
    if checks.iter().any(|c| c.status == "fail") {
        1
    } else {
        0
    }
}

/// Finds a Python interpreter on `PATH` to run `pip` through — this
/// binary has no `sys.executable` of its own (it isn't running inside
/// a Python process), and yt-dlp is only ever invoked as a subprocess
/// by the yt-dlp-dependent connectors/`dbs capture` (gap-analysis.md's
/// Decisions section, item 3), never linked into this binary. Tries
/// `python3` before `python`, matching most systems' convention of
/// `python3` being the unambiguous name.
pub(super) fn find_python() -> Option<&'static str> {
    ["python3", "python"].into_iter().find(|candidate| {
        std::process::Command::new(candidate)
            .arg("--version")
            .output()
            .is_ok()
    })
}

/// Mirrors the reference's `update-ytdlp` command: `pip install
/// --upgrade "yt-dlp[default]"` through whichever Python interpreter
/// is on `PATH`.
pub(super) fn cmd_update_ytdlp(dry_run: bool) -> i32 {
    let Some(python) = find_python() else {
        eprintln!("no python3/python found on PATH \u{2014} needed to run pip");
        return CONFIG_ERROR_EXIT_CODE;
    };
    let pip_args = ["-m", "pip", "install", "--upgrade", "yt-dlp[default]"];
    println!("$ {python} {}", pip_args.join(" "));
    if dry_run {
        return 0;
    }

    match std::process::Command::new(python).args(pip_args).status() {
        Ok(status) => {
            let code = status.code().unwrap_or(1);
            if code == 0 {
                println!("yt-dlp upgraded. Restart any running `dbs serve` to pick it up.");
            }
            code
        }
        Err(e) => {
            eprintln!("failed to run {python}: {e}");
            CONFIG_ERROR_EXIT_CODE
        }
    }
}

/// Builds the `dbs schedule` snippet text for `config_path`/`interval`
/// on the given platform. Pure and platform-parameterized (rather than
/// `cfg!`-gated) so both branches are exercisable from a single test
/// run regardless of which OS actually built the binary; `cmd_schedule`
/// passes the real `cfg!(target_os = "windows")` at the only call site
/// that needs to know.
///
/// The Windows branch mirrors the reference's Linux cron+systemd
/// snippets in spirit (a ready-to-paste unattended-run recipe) but has
/// no reference to port from — this repo's cross-platform floor
/// (gap-analysis.md) covers Windows from round 1, and `schtasks` is
/// the standard CLI-scriptable equivalent of cron/systemd there.
pub(super) fn render_schedule(config_path: &Path, interval: &str, windows: bool) -> String {
    let cfg_display = config_path.display();
    if windows {
        let schtasks_schedule = if interval == "hourly" {
            "/SC HOURLY".to_string()
        } else {
            "/SC DAILY /ST 03:00".to_string()
        };
        format!(
            "# Windows Task Scheduler (run from an elevated PowerShell or Command Prompt):\n\
             schtasks /Create /TN \"DailyBackupSystem\" /TR \"dbs --config {cfg_display} backup --all\" {schtasks_schedule} /F\n\
             # remove with: schtasks /Delete /TN \"DailyBackupSystem\" /F\n"
        )
    } else {
        let cron_time = if interval == "hourly" {
            "0 * * * *"
        } else {
            "0 3 * * *"
        };
        format!(
            "# crontab -e   (runs the backup and logs output)\n\
             {cron_time} dbs --config {cfg_display} backup --all >> ~/dbs.log 2>&1\n\
             \n\
             # systemd: ~/.config/systemd/user/dbs.service\n\
             [Unit]\nDescription=Daily Backup System\n\n[Service]\nType=oneshot\n\
             ExecStart=dbs --config {cfg_display} backup --all\n\
             \n\
             # systemd timer: ~/.config/systemd/user/dbs.timer\n\
             [Unit]\nDescription=Run dbs daily\n\n[Timer]\nOnCalendar=*-*-* 03:00:00\n\
             Persistent=true\n\n[Install]\nWantedBy=timers.target\n\
             # enable with: systemctl --user enable --now dbs.timer\n"
        )
    }
}

/// Mirrors the reference's `schedule` command.
pub(super) fn cmd_schedule(config_path: &Path, interval: &str) -> i32 {
    if interval != "daily" && interval != "hourly" {
        eprintln!("error: unrecognized --interval {interval:?}; expected \"daily\" or \"hourly\".");
        return CONFIG_ERROR_EXIT_CODE;
    }
    let absolute = std::path::absolute(config_path).unwrap_or_else(|_| config_path.to_path_buf());
    print!(
        "{}",
        render_schedule(&absolute, interval, cfg!(target_os = "windows"))
    );
    0
}

#[cfg(test)]
mod schedule_tests {
    //! `render_schedule` takes `windows` as a plain argument (not a
    //! `cfg!(target_os = ...)` check inside the function) specifically
    //! so both platform branches are testable in one run, regardless
    //! of which OS actually built and ran the test binary.

    use super::*;

    #[test]
    fn linux_daily_prints_cron_systemd_service_and_timer_with_the_config_path() {
        let out = render_schedule(Path::new("/home/me/dbs.toml"), "daily", false);
        assert!(out.contains("crontab -e"), "{out}");
        assert!(
            out.contains("0 3 * * * dbs --config /home/me/dbs.toml backup --all"),
            "{out}"
        );
        assert!(out.contains("~/.config/systemd/user/dbs.service"), "{out}");
        assert!(out.contains("Type=oneshot"), "{out}");
        assert!(
            out.contains("ExecStart=dbs --config /home/me/dbs.toml backup --all"),
            "{out}"
        );
        assert!(out.contains("~/.config/systemd/user/dbs.timer"), "{out}");
        assert!(out.contains("OnCalendar=*-*-* 03:00:00"), "{out}");
        assert!(out.contains("WantedBy=timers.target"), "{out}");
    }

    #[test]
    fn linux_hourly_changes_only_the_cron_time() {
        let out = render_schedule(Path::new("/home/me/dbs.toml"), "hourly", false);
        assert!(
            out.contains("0 * * * * dbs --config /home/me/dbs.toml backup --all"),
            "{out}"
        );
        // The systemd timer isn't parameterized by interval, matching
        // the reference exactly (its own inconsistency, not a bug to
        // "fix" in the port).
        assert!(out.contains("OnCalendar=*-*-* 03:00:00"), "{out}");
    }

    #[test]
    fn linux_snippet_has_no_windows_content() {
        let out = render_schedule(Path::new("/home/me/dbs.toml"), "daily", false);
        assert!(!out.contains("schtasks"), "{out}");
    }

    #[test]
    fn windows_daily_prints_a_schtasks_create_command_with_the_config_path() {
        let out = render_schedule(Path::new(r"C:\Users\me\dbs.toml"), "daily", true);
        assert!(out.contains("schtasks /Create"), "{out}");
        assert!(
            out.contains(r#"/TR "dbs --config C:\Users\me\dbs.toml backup --all""#),
            "{out}"
        );
        assert!(out.contains("/SC DAILY"), "{out}");
        assert!(out.contains("/ST 03:00"), "{out}");
        assert!(out.contains("schtasks /Delete"), "{out}");
    }

    #[test]
    fn windows_hourly_uses_the_hourly_schedule_flag() {
        let out = render_schedule(Path::new(r"C:\Users\me\dbs.toml"), "hourly", true);
        assert!(out.contains("/SC HOURLY"), "{out}");
        assert!(!out.contains("/SC DAILY"), "{out}");
    }

    #[test]
    fn windows_snippet_has_no_cron_or_systemd_content() {
        let out = render_schedule(Path::new(r"C:\Users\me\dbs.toml"), "daily", true);
        assert!(!out.contains("crontab"), "{out}");
        assert!(!out.contains("systemd"), "{out}");
    }
}
