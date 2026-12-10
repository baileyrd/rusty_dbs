//! Read-only views over storage: status, history, browsing, metrics, and source/connector listings.
use chrono::Utc;
use serde_json::Value;

use super::schedule::{is_due, next_due_at};
use super::BackupService;
use crate::capabilities::ItemKind;
use crate::errors::DbsError;
use crate::models::{ConnectorInfo, SourceStatus};
use crate::storage::{ExportQuery, ItemRow};
use crate::timeutil::parse_iso;

impl<'a> BackupService<'a> {
    /// One [`SourceStatus`] per named source (every configured source if
    /// `name` is `None`, sorted by name — see [`BackupAllOptions`]'s doc
    /// on `HashMap` iteration order).
    pub fn status(&self, name: Option<&str>) -> Result<Vec<SourceStatus>, DbsError> {
        let names: Vec<String> = match name {
            Some(n) => vec![n.to_string()],
            None => {
                let mut v: Vec<String> = self.config.sources.keys().cloned().collect();
                v.sort();
                v
            }
        };
        let now = Utc::now();
        let mut out = Vec::with_capacity(names.len());
        for n in &names {
            let sc = self.config.sources.get(n);
            let type_ = sc
                .map(|s| s.type_.clone())
                .unwrap_or_else(|| "?".to_string());
            let enabled = sc.map(|s| s.enabled).unwrap_or(false);
            let requires_vpn = sc.map(|s| s.requires_vpn).unwrap_or(false);
            let schedule = sc
                .and_then(|s| s.schedule.clone())
                .unwrap_or_else(|| "daily".to_string());

            let source = self.storage.get_source(n)?;
            let recent = match &source {
                Some(src) => self.storage.recent_runs(Some(src.id), 50)?,
                None => Vec::new(),
            };
            let last_started = recent
                .first()
                .and_then(|r| r.get("started_at"))
                .and_then(|v| v.as_str())
                .and_then(|s| parse_iso(Some(s)));
            let next_due = next_due_at(last_started, &schedule);
            let due_now = enabled && is_due(last_started, &schedule, now);

            let Some(src) = source else {
                out.push(SourceStatus {
                    name: n.clone(),
                    type_,
                    enabled,
                    total_items: 0,
                    live_items: 0,
                    deleted_items: 0,
                    last_run_status: None,
                    last_run_at: None,
                    last_mode: None,
                    run_count: 0,
                    watermark: None,
                    has_interrupted_runs: false,
                    schedule,
                    next_due_at: next_due,
                    due_now,
                    requires_vpn,
                });
                continue;
            };
            let (total, live, deleted) = self.storage.item_counts(src.id)?;
            let last = recent.first();
            let (_, watermark) = self.storage.load_cursor(src.id)?;
            out.push(SourceStatus {
                name: n.clone(),
                type_,
                enabled,
                total_items: total,
                live_items: live,
                deleted_items: deleted,
                last_run_status: last
                    .and_then(|r| r.get("status"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                last_run_at: last_started,
                last_mode: last
                    .and_then(|r| r.get("mode"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                run_count: self.storage.get_run_count(src.id)?,
                watermark,
                has_interrupted_runs: recent
                    .iter()
                    .any(|r| r.get("status").and_then(|v| v.as_str()) == Some("interrupted")),
                schedule,
                next_due_at: next_due,
                due_now,
                requires_vpn,
            });
        }
        Ok(out)
    }

    /// Recent runs for one source, or across all sources if `name` is
    /// `None`. Empty (not an error) if `name` doesn't match a source
    /// that's ever been backed up.
    pub fn history(&self, name: Option<&str>, limit: u32) -> Result<Vec<ItemRow>, DbsError> {
        let source_id = match name {
            Some(n) => match self.storage.get_source(n)? {
                Some(s) => Some(s.id),
                None => return Ok(Vec::new()),
            },
            None => None,
        };
        self.storage.recent_runs(source_id, limit)
    }

    /// Paginated, filterable, searchable item listing — the CLI/web
    /// counterpart of the Browse tab. Delegates to
    /// [`Storage::browse_items`] (FTS5 when the backend has it, LIKE
    /// otherwise — see [`crate::storage::sqlite_storage`]'s doc-comment).
    pub fn browse_items(
        &self,
        query: &ExportQuery,
        text: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<ItemRow>, u64), DbsError> {
        self.storage.browse_items(query, text, limit, offset)
    }

    /// Full detail for one item (raw payload + its media list), by
    /// internal id. Delegates to [`Storage::get_item`].
    pub fn get_item(&self, item_id: i64) -> Result<Option<ItemRow>, DbsError> {
        self.storage.get_item(item_id)
    }

    /// Aggregate item/media/revision counts — the CLI/web counterpart
    /// of the metrics strip. Delegates to [`Storage::metrics`].
    pub fn metrics(&self) -> Result<ItemRow, DbsError> {
        self.storage.metrics()
    }

    /// One row per configured source, in config order — `name`/`type`/
    /// `enabled`/`schedule`/`backed_up` (whether it has ever produced a
    /// `sources` row, i.e. run at least once). Mirrors the reference's
    /// `list_sources`.
    pub fn list_sources(&self) -> Result<Vec<ItemRow>, DbsError> {
        let mut names: Vec<&String> = self.config.sources.keys().collect();
        names.sort();
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let sc = &self.config.sources[name];
            let backed_up = self.storage.get_source(name)?.is_some();
            let mut row = ItemRow::new();
            row.insert("name".to_string(), Value::from(name.clone()));
            row.insert("type".to_string(), Value::from(sc.type_.clone()));
            row.insert("enabled".to_string(), Value::from(sc.enabled));
            row.insert(
                "schedule".to_string(),
                sc.schedule.clone().map(Value::from).unwrap_or(Value::Null),
            );
            row.insert("backed_up".to_string(), Value::from(backed_up));
            out.push(row);
        }
        Ok(out)
    }

    /// One [`ConnectorInfo`] per registry entry, in discovery order.
    /// Mirrors the reference's `list_connectors`. `item_kinds` carries
    /// only the handshake's bare kind names — the connector's own
    /// richer per-kind `display_name`/`description` (Python's
    /// `cls.item_kinds`) isn't part of the spawn/handshake protocol
    /// (ADR-0001 step 1), so both fields fall back to the name itself.
    pub fn list_connectors(&self) -> Vec<ConnectorInfo> {
        self.registry
            .all()
            .into_iter()
            .map(|rc| ConnectorInfo {
                type_: rc.type_.clone(),
                plugin_id: rc.plugin_id.clone(),
                dist_name: rc.dist_name.clone(),
                is_builtin: rc.is_builtin,
                display_name: rc
                    .handshake
                    .display_name
                    .clone()
                    .unwrap_or_else(|| rc.type_.clone()),
                description: rc.handshake.description.clone().unwrap_or_default(),
                capabilities: rc.handshake.capabilities.clone(),
                item_kinds: rc
                    .handshake
                    .item_kinds
                    .iter()
                    .map(|k| ItemKind {
                        name: k.clone(),
                        display_name: k.clone(),
                        description: String::new(),
                    })
                    .collect(),
                secret_keys: rc.handshake.secret_keys.clone(),
                config_schema: rc.handshake.config_schema.clone(),
                auth_capture: rc.handshake.auth_capture.clone(),
            })
            .collect()
    }

    /// Validates every configured source's connector type is
    /// resolvable in the registry. Returns `(name, error_or_none)`,
    /// in config order. Mirrors the reference's `check_sources` — the
    /// per-option Pydantic-model validation it also does has no
    /// analogue here (a subprocess connector doesn't expose a config
    /// schema to validate against in-process, only at handshake time),
    /// so this checks connector *resolvability*, the one thing this
    /// registry can answer without spawning anything.
    pub fn check_sources(&self) -> Vec<(String, Option<String>)> {
        let mut names: Vec<&String> = self.config.sources.keys().collect();
        names.sort();
        names
            .into_iter()
            .map(|name| {
                let sc = &self.config.sources[name];
                let err = if self.registry.get(&sc.type_).is_some() {
                    None
                } else {
                    Some(format!("connector plugin not found: {}", sc.type_))
                };
                (name.clone(), err)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::registry::ConnectorRegistry;

    use crate::service::test_support::*;
    use crate::service::{BackupService, BackupSourceOptions};

    use crate::storage::{BatchResult, Storage};

    #[test]
    fn status_reports_zeroed_snapshot_for_a_never_backed_up_source() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let statuses = service.status(Some("a")).unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].name, "a");
        assert_eq!(statuses[0].total_items, 0);
        assert!(statuses[0].last_run_status.is_none());
    }

    #[test]
    fn status_reflects_item_counts_and_last_run_after_a_backup() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        // FakeStorage::upsert_source assigns the first-ever source id 1
        // deterministically, so this can be pre-seeded before the backup
        // run that will register "a" as that first source.
        storage.counts_by_source.insert(1, (5, 5, 0));
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let stats = BatchResult {
            created: 5,
            ..Default::default()
        };
        let runner = ScriptedRunner::success(stats, 5);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        service
            .backup_source("a", &BackupSourceOptions::default())
            .unwrap();

        let statuses = service.status(None).unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].total_items, 5);
        assert_eq!(statuses[0].last_run_status.as_deref(), Some("success"));
        assert_eq!(statuses[0].last_mode.as_deref(), Some("full"));
    }

    #[test]
    fn history_returns_empty_for_an_unknown_source_name() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        assert!(service.history(Some("missing"), 10).unwrap().is_empty());
    }

    #[test]
    fn list_sources_reports_type_enabled_and_backed_up_state() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut disabled = test_source_config("b", "raindrop");
        disabled.enabled = false;
        sources.insert("b".to_string(), disabled);

        let mut storage = FakeStorage::default();
        // "a" has actually been backed up before; "b" never has.
        storage
            .upsert_source("a", "raindrop", "test:raindrop", "{}", 1)
            .unwrap();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let rows = service.list_sources().unwrap();
        assert_eq!(rows.len(), 2);
        let a = rows.iter().find(|r| r["name"] == "a").unwrap();
        assert_eq!(a["type"], "raindrop");
        assert_eq!(a["enabled"], true);
        assert_eq!(a["backed_up"], true);
        let b = rows.iter().find(|r| r["name"] == "b").unwrap();
        assert_eq!(b["enabled"], false);
        assert_eq!(b["backed_up"], false);
    }

    #[test]
    fn list_connectors_maps_registered_connectors_to_connector_info() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let infos = service.list_connectors();
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].type_, "raindrop");
        assert!(infos[0].is_builtin);
        assert_eq!(infos[0].item_kinds.len(), 1);
        assert_eq!(infos[0].item_kinds[0].name, "item");
    }

    #[test]
    fn check_sources_reports_ok_for_a_registered_type_and_an_error_for_an_unregistered_one() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "unregistered"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let results: HashMap<String, Option<String>> =
            service.check_sources().into_iter().collect();
        assert_eq!(results["a"], None);
        assert!(results["b"].as_ref().unwrap().contains("unregistered"));
    }
}
