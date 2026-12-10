//! Pure scheduling policy: due-date windows, run-mode selection and the VPN guard.
use chrono::{DateTime, Duration as ChronoDuration, Utc};

use super::BackupService;
use crate::capabilities::Capabilities;
use crate::config::{Config, SourceConfig, VpnGuard};
use crate::errors::DbsError;
use crate::models::{Cursor, RunResult};
use crate::netns::in_named_netns;
use crate::timeutil::parse_iso;

/// Reconcile cadence fallback when a source declares none — mirrors the
/// reference's `_DEFAULT_RECONCILE_EVERY`.
pub(super) const DEFAULT_RECONCILE_EVERY: u32 = 7;

/// Per-cadence "due again after" window, deliberately short of its
/// nominal period (daily -> 20h, not 24h) so a timer firing at slightly
/// varying times (cron drift, a laptop waking late) never skips a whole
/// period. Unknown/missing schedules fall back to daily, same as the
/// reference.
pub(super) fn schedule_slack(schedule: &str) -> ChronoDuration {
    match schedule.to_ascii_lowercase().as_str() {
        "hourly" => ChronoDuration::minutes(50),
        "weekly" => ChronoDuration::days(6),
        _ => ChronoDuration::hours(20),
    }
}

/// `None` means due right now (never run, or unreadable history) —
/// mirrors the reference's `_next_due_at`.
pub(super) fn next_due_at(
    last_started: Option<DateTime<Utc>>,
    schedule: &str,
) -> Option<DateTime<Utc>> {
    last_started.map(|last| last + schedule_slack(schedule))
}

pub(super) fn is_due(
    last_started: Option<DateTime<Utc>>,
    schedule: &str,
    now: DateTime<Utc>,
) -> bool {
    match next_due_at(last_started, schedule) {
        Some(due) => now >= due,
        None => true,
    }
}

/// Picks a run mode, mirroring the reference's `_choose_mode` exactly:
/// an explicit `force_full` always wins; a connector that can't do
/// incremental fetches always runs full; `force_reconcile` only applies
/// when the connector supports full enumeration; a first-ever run (no
/// cursor) is full when the connector can fully enumerate, else
/// incremental; an explicit `mode` of incremental/reconcile/full is
/// honored (downgrading an unsupported `reconcile` to `incremental`);
/// otherwise ("auto") reconciles every `reconcile_every_runs` runs.
#[allow(clippy::too_many_arguments)]
pub(super) fn choose_mode(
    mode: &str,
    force_full: bool,
    force_reconcile: bool,
    cursor: Option<&Cursor>,
    run_count: u64,
    reconcile_every_runs: Option<u32>,
    caps: &Capabilities,
) -> String {
    if force_full || !caps.supports_incremental {
        return "full".to_string();
    }
    if force_reconcile && caps.supports_full_enumeration {
        return "reconcile".to_string();
    }
    if cursor.is_none() {
        return if caps.supports_full_enumeration {
            "full"
        } else {
            "incremental"
        }
        .to_string();
    }
    if mode == "incremental" || mode == "reconcile" || mode == "full" {
        if mode == "reconcile" && !caps.supports_full_enumeration {
            return "incremental".to_string();
        }
        return mode.to_string();
    }
    // "auto"
    let every = reconcile_every_runs
        .filter(|&e| e > 0)
        .unwrap_or(DEFAULT_RECONCILE_EVERY) as u64;
    if caps.supports_full_enumeration && run_count.is_multiple_of(every) {
        "reconcile".to_string()
    } else {
        "incremental".to_string()
    }
}

/// Refuses a `requires_vpn` source launched outside `config.vpn_netns`
/// (the recorded failure mode for IP-blocked connectors: an off-VPN run
/// silently exposes the host IP). `vpn_guard` downgrades this to
/// proceed-anyway (`Warn`) or disables it (`Off`); already being inside
/// the namespace always proceeds. Returns `Some(Skipped result)` to
/// abort the run, `None` to proceed — mirrors the reference's
/// `_vpn_guard_skip`. Logging the warn-path message is deferred (this
/// crate has no logging framework wired in yet).
pub(super) fn vpn_guard_skip(
    config: &Config,
    name: &str,
    sc: &SourceConfig,
    now: DateTime<Utc>,
) -> Option<RunResult> {
    if !sc.requires_vpn || config.vpn_guard == VpnGuard::Off {
        return None;
    }
    if in_named_netns(&config.vpn_netns) {
        return None;
    }
    if config.vpn_guard == VpnGuard::Warn {
        return None;
    }
    let msg = format!(
        "{name} is marked requires_vpn but this process is not in the {:?} network \
         namespace — run it through the VPN wrapper, e.g. `{} dbs backup {name}`",
        config.vpn_netns, config.vpn_exec
    );
    Some(RunResult::skipped(name, now, msg))
}

impl<'a> BackupService<'a> {
    /// Mirrors the reference's `_is_due`: `true` if `name`'s `schedule`
    /// cadence has elapsed since its last run (or it has never run at
    /// all — a never-run source is always due).
    pub(super) fn source_is_due(&self, name: &str, now: DateTime<Utc>) -> Result<bool, DbsError> {
        let last_started = match self.storage.get_source(name)? {
            Some(src) => self
                .storage
                .recent_runs(Some(src.id), 1)?
                .first()
                .and_then(|r| r.get("started_at"))
                .and_then(|v| v.as_str())
                .and_then(|s| parse_iso(Some(s))),
            None => None,
        };
        let schedule = self
            .config
            .sources
            .get(name)
            .and_then(|sc| sc.schedule.clone())
            .unwrap_or_else(|| "daily".to_string());
        Ok(is_due(last_started, &schedule, now))
    }

    /// Every enabled source whose `schedule` cadence has elapsed (or
    /// that has never run at all) as of `now` — mirrors the
    /// reference's `due_sources`. `dbs serve --schedule`'s background
    /// loop (issue #190) calls this before starting a job, so an idle
    /// tick with nothing due never spawns one — `backup_all`'s own
    /// `only_due` filter would happily no-op on an empty source list,
    /// but that would still mean one job-history entry per idle tick.
    pub fn due_sources(&self, now: DateTime<Utc>) -> Result<Vec<String>, DbsError> {
        let mut names: Vec<&String> = self
            .config
            .sources
            .iter()
            .filter(|(_, sc)| sc.enabled)
            .map(|(name, _)| name)
            .collect();
        names.sort();
        let mut due = Vec::with_capacity(names.len());
        for name in names {
            if self.source_is_due(name, now)? {
                due.push(name.clone());
            }
        }
        Ok(due)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::{Duration as ChronoDuration, Utc};

    use super::*;

    use crate::config::VpnGuard;

    use crate::models::{Cursor, RunStatus};

    use crate::service::test_support::*;

    #[test]
    fn choose_mode_force_full_always_wins() {
        let c = caps(true, true);
        assert_eq!(choose_mode("auto", true, false, None, 0, None, &c), "full");
    }

    #[test]
    fn choose_mode_incremental_incapable_connector_always_runs_full() {
        let c = caps(false, true);
        assert_eq!(choose_mode("auto", false, false, None, 5, None, &c), "full");
    }

    #[test]
    fn choose_mode_force_reconcile_requires_full_enumeration_support() {
        let cursor = Cursor {
            value: serde_json::json!({}),
        };
        let with_enum = caps(true, true);
        assert_eq!(
            choose_mode("auto", false, true, Some(&cursor), 1, None, &with_enum),
            "reconcile"
        );
        let without_enum = caps(true, false);
        assert_eq!(
            choose_mode("auto", false, true, Some(&cursor), 1, None, &without_enum),
            "incremental"
        );
    }

    #[test]
    fn choose_mode_first_run_is_full_or_incremental_by_enumeration_support() {
        let with_enum = caps(true, true);
        assert_eq!(
            choose_mode("auto", false, false, None, 0, None, &with_enum),
            "full"
        );
        let without_enum = caps(true, false);
        assert_eq!(
            choose_mode("auto", false, false, None, 0, None, &without_enum),
            "incremental"
        );
    }

    #[test]
    fn choose_mode_explicit_mode_is_honored_with_reconcile_downgrade() {
        let cursor = Cursor {
            value: serde_json::json!({}),
        };
        let c = caps(true, false);
        assert_eq!(
            choose_mode("full", false, false, Some(&cursor), 1, None, &c),
            "full"
        );
        assert_eq!(
            choose_mode("reconcile", false, false, Some(&cursor), 1, None, &c),
            "incremental"
        );
    }

    #[test]
    fn choose_mode_auto_reconciles_every_n_runs() {
        let cursor = Cursor {
            value: serde_json::json!({}),
        };
        let c = caps(true, true);
        assert_eq!(
            choose_mode("auto", false, false, Some(&cursor), 3, Some(3), &c),
            "reconcile"
        );
        assert_eq!(
            choose_mode("auto", false, false, Some(&cursor), 4, Some(3), &c),
            "incremental"
        );
        // 0 is treated as "unset" (falls back to DEFAULT_RECONCILE_EVERY),
        // same as the reference's `sc.reconcile_every_runs or DEFAULT`.
        assert_eq!(
            choose_mode("auto", false, false, Some(&cursor), 7, Some(0), &c),
            "reconcile"
        );
    }

    #[test]
    fn vpn_guard_skip_is_none_when_not_required() {
        let config = test_config(HashMap::new());
        let sc = test_source_config("a", "raindrop");
        assert!(vpn_guard_skip(&config, "a", &sc, Utc::now()).is_none());
    }

    #[test]
    fn vpn_guard_skip_is_none_when_guard_is_off() {
        let mut config = test_config(HashMap::new());
        config.vpn_guard = VpnGuard::Off;
        let mut sc = test_source_config("a", "raindrop");
        sc.requires_vpn = true;
        assert!(vpn_guard_skip(&config, "a", &sc, Utc::now()).is_none());
    }

    #[test]
    fn vpn_guard_skip_skips_when_required_and_not_in_namespace() {
        let config = test_config(HashMap::new());
        let mut sc = test_source_config("a", "raindrop");
        sc.requires_vpn = true;
        let result = vpn_guard_skip(&config, "a", &sc, Utc::now()).unwrap();
        assert_eq!(result.status, RunStatus::Skipped);
        assert!(result.error.unwrap().contains("requires_vpn"));
    }

    #[test]
    fn vpn_guard_skip_proceeds_when_guard_is_warn() {
        let mut config = test_config(HashMap::new());
        config.vpn_guard = VpnGuard::Warn;
        let mut sc = test_source_config("a", "raindrop");
        sc.requires_vpn = true;
        assert!(vpn_guard_skip(&config, "a", &sc, Utc::now()).is_none());
    }

    #[test]
    fn next_due_at_is_none_for_a_never_run_source() {
        assert!(next_due_at(None, "daily").is_none());
    }

    #[test]
    fn is_due_is_true_when_never_run() {
        assert!(is_due(None, "daily", Utc::now()));
    }

    #[test]
    fn is_due_respects_the_daily_slack_window() {
        let now = Utc::now();
        let just_ran = now - ChronoDuration::hours(1);
        assert!(!is_due(Some(just_ran), "daily", now));
        let long_ago = now - ChronoDuration::hours(21);
        assert!(is_due(Some(long_ago), "daily", now));
    }
}
