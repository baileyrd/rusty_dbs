use std::collections::HashMap;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::*;
use crate::cancel::CancelToken;
use crate::capabilities::Capabilities;
use crate::config::{Config, SourceConfig, VpnGuard};
use crate::errors::{ConnectorError, DbsError};
use crate::models::{Cursor, RunStatus};
use crate::registry::RegisteredConnector;
use crate::storage::{BatchResult, ItemRow, Storage};
use crate::timeutil::parse_iso;

pub(super) fn caps(supports_incremental: bool, supports_full_enumeration: bool) -> Capabilities {
    Capabilities {
        supports_incremental,
        supports_full_enumeration,
        requires_auth: false,
        ..Capabilities::default()
    }
}

pub(super) fn test_source_config(name: &str, type_: &str) -> SourceConfig {
    SourceConfig {
        name: name.to_string(),
        type_: type_.to_string(),
        enabled: true,
        schedule: None,
        reconcile_every_runs: None,
        store_media: false,
        max_media_mb: 0,
        requires_vpn: false,
        keep_revisions: 0,
        export: None,
        options: HashMap::new(),
    }
}

pub(super) fn test_config(sources: HashMap<String, SourceConfig>) -> Config {
    Config {
        database: ":memory:".to_string(),
        export_dir: String::new(),
        download_root: String::new(),
        default_overlap_seconds: 0,
        vpn_exec: "sudo vpn-netns exec".to_string(),
        vpn_status: String::new(),
        vpn_netns: "rusty-dbs-test-netns-that-does-not-exist".to_string(),
        vpn_guard: VpnGuard::Skip,
        notify_url: None,
        notify_on: crate::config::NotifyOn::default(),
        http_timeout: 30.0,
        http_rate_limit_per_min: 0,
        batch_max: 0,
        sweep_safety_fraction: 0.5,
        parallel: 1,
        sources,
        connectors: HashMap::new(),
        connectors_dir: None,
        base_dir: std::path::PathBuf::new(),
        source_path: None,
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct FakeRun {
    pub(super) source_id: i64,
    pub(super) status: String,
    pub(super) mode: String,
    pub(super) started_at: String,
}

#[derive(Default)]
pub(super) struct FakeStorage {
    pub(super) sources: HashMap<String, crate::storage::SourceRecord>,
    pub(super) next_source_id: i64,
    pub(super) runs: HashMap<i64, FakeRun>,
    pub(super) next_run_id: i64,
    pub(super) run_counts: HashMap<i64, u64>,
    pub(super) cursors: HashMap<i64, (Option<Cursor>, Option<DateTime<Utc>>)>,
    pub(super) locks: std::collections::HashSet<i64>,
    pub(super) counts_by_source: HashMap<i64, (u64, u64, u64)>,
    pub(super) reap_calls: usize,
    /// `source_id -> (external_id -> content_hash)`, for a real
    /// (not `unimplemented!()`) `upsert_items` the restore tests
    /// need to exercise created/updated/unchanged classification.
    pub(super) items_by_source: HashMap<i64, HashMap<String, String>>,
    /// `integrity_check`'s canned return value — defaults to `""`
    /// (an unrealistic sentinel; verify tests set it explicitly to
    /// `"ok"` or a failure string, since no test but verify's own
    /// cares what this returns).
    pub(super) integrity: String,
    /// When set, `load_cursor` for this source id errors instead
    /// of returning normally — how verify tests exercise the
    /// "unparseable cursor" issue path.
    pub(super) unparseable_cursor: Option<i64>,
    /// Canned rows for `iter_items`/`iter_revisions`/
    /// `iter_media_blobs` — export tests populate these directly
    /// rather than modeling real query filtering.
    pub(super) export_items: Vec<ItemRow>,
    pub(super) export_revisions: Vec<ItemRow>,
    pub(super) export_media_blobs: Vec<ItemRow>,
    /// `(source_id, keep)` pairs `maintain` tests assert
    /// `prune_revisions` was actually called with.
    pub(super) prune_revisions_calls: Vec<(i64, u32)>,
    /// Fixed per-call return value `prune_revisions` reports back.
    pub(super) prune_revisions_return: u64,
    /// When set, `vacuum_into` succeeds and returns this byte
    /// count instead of the trait default's "not supported" error.
    pub(super) vacuum_into_bytes: Option<u64>,
}

impl Storage for FakeStorage {
    fn migrate(&mut self) -> Result<(), DbsError> {
        Ok(())
    }
    fn close(&mut self) {}

    fn upsert_source(
        &mut self,
        name: &str,
        type_: &str,
        plugin_id: &str,
        config_json: &str,
        schema_version: u32,
    ) -> Result<crate::storage::SourceRecord, DbsError> {
        self.next_source_id += 1;
        let id = self
            .sources
            .get(name)
            .map(|s| s.id)
            .unwrap_or(self.next_source_id);
        let record = crate::storage::SourceRecord {
            id,
            name: name.to_string(),
            type_: type_.to_string(),
            plugin_id: plugin_id.to_string(),
            config_json: config_json.to_string(),
            schema_version,
            enabled: true,
            created_at: "2026-01-01T00:00:00Z".to_string(),
        };
        self.sources.insert(name.to_string(), record.clone());
        Ok(record)
    }
    fn get_source(&self, name: &str) -> Result<Option<crate::storage::SourceRecord>, DbsError> {
        Ok(self.sources.get(name).cloned())
    }
    fn list_sources(&self) -> Result<Vec<crate::storage::SourceRecord>, DbsError> {
        Ok(self.sources.values().cloned().collect())
    }
    fn delete_source(&mut self, _: &str) -> Result<bool, DbsError> {
        unimplemented!()
    }

    fn begin_run(
        &mut self,
        source_id: i64,
        _plugin_id: &str,
        mode: &str,
        _cursor_before: Option<&str>,
    ) -> Result<i64, DbsError> {
        self.next_run_id += 1;
        let run_id = self.next_run_id;
        self.runs.insert(
            run_id,
            FakeRun {
                source_id,
                status: "running".to_string(),
                mode: mode.to_string(),
                started_at: format!("2026-01-01T00:{:02}:00Z", run_id % 60),
            },
        );
        Ok(run_id)
    }
    fn finish_run(
        &mut self,
        run_id: i64,
        status: &str,
        _stats: &BatchResult,
        _items_seen: u64,
        _cursor_after: Option<&str>,
        _error: Option<&str>,
        _warnings: &[String],
    ) -> Result<(), DbsError> {
        if let Some(run) = self.runs.get_mut(&run_id) {
            run.status = status.to_string();
        }
        Ok(())
    }
    fn reap_interrupted_runs(&mut self) -> Result<Vec<i64>, DbsError> {
        self.reap_calls += 1;
        let ids: Vec<i64> = self
            .runs
            .iter()
            .filter(|(_, r)| r.status == "running")
            .map(|(id, _)| *id)
            .collect();
        for id in &ids {
            self.runs.get_mut(id).unwrap().status = "interrupted".to_string();
        }
        Ok(ids)
    }
    fn recent_runs(&self, source_id: Option<i64>, limit: u32) -> Result<Vec<ItemRow>, DbsError> {
        let mut rows: Vec<(&i64, &FakeRun)> = self
            .runs
            .iter()
            .filter(|(_, r)| source_id.is_none_or(|sid| r.source_id == sid))
            .collect();
        rows.sort_by(|a, b| b.0.cmp(a.0));
        Ok(rows
            .into_iter()
            .take(limit as usize)
            .map(|(id, r)| {
                let mut row = ItemRow::new();
                row.insert("id".to_string(), serde_json::Value::from(*id));
                row.insert(
                    "status".to_string(),
                    serde_json::Value::from(r.status.clone()),
                );
                row.insert("mode".to_string(), serde_json::Value::from(r.mode.clone()));
                row.insert(
                    "started_at".to_string(),
                    serde_json::Value::from(r.started_at.clone()),
                );
                row
            })
            .collect())
    }

    fn upsert_items(
        &mut self,
        source_id: i64,
        _run_id: i64,
        items: &[crate::storage::PreparedItem],
        _store_media: bool,
        _max_media_bytes: u64,
    ) -> Result<BatchResult, DbsError> {
        let mut result = BatchResult::default();
        let store = self.items_by_source.entry(source_id).or_default();
        for item in items {
            match store.get(&item.external_id) {
                Some(existing_hash) if existing_hash == &item.content_hash => {
                    result.unchanged += 1;
                }
                Some(_) => {
                    result.updated += 1;
                    store.insert(item.external_id.clone(), item.content_hash.clone());
                }
                None => {
                    result.created += 1;
                    store.insert(item.external_id.clone(), item.content_hash.clone());
                }
            }
        }
        Ok(result)
    }
    fn soft_delete_missing(
        &mut self,
        _: i64,
        _: &std::collections::HashSet<String>,
        _: i64,
        _: Option<&str>,
    ) -> Result<u64, DbsError> {
        unimplemented!()
    }
    fn live_external_ids(
        &self,
        _: i64,
        _: Option<&str>,
    ) -> Result<std::collections::HashSet<String>, DbsError> {
        unimplemented!()
    }

    fn save_cursor(
        &mut self,
        source_id: i64,
        cursor: Option<&Cursor>,
        watermark: Option<&str>,
        _run_id: i64,
    ) -> Result<(), DbsError> {
        self.cursors
            .insert(source_id, (cursor.cloned(), parse_iso(watermark)));
        Ok(())
    }
    fn load_cursor(
        &self,
        source_id: i64,
    ) -> Result<(Option<Cursor>, Option<DateTime<Utc>>), DbsError> {
        if self.unparseable_cursor == Some(source_id) {
            return Err(DbsError::Storage("cursor is not valid JSON".to_string()));
        }
        Ok(self
            .cursors
            .get(&source_id)
            .cloned()
            .unwrap_or((None, None)))
    }
    fn get_run_count(&self, source_id: i64) -> Result<u64, DbsError> {
        Ok(*self.run_counts.get(&source_id).unwrap_or(&0))
    }
    fn increment_run_count(&mut self, source_id: i64) -> Result<(), DbsError> {
        *self.run_counts.entry(source_id).or_insert(0) += 1;
        Ok(())
    }

    fn acquire_lock(&mut self, source_id: i64, _run_id: i64) -> Result<bool, DbsError> {
        Ok(self.locks.insert(source_id))
    }
    fn release_lock(&mut self, source_id: i64) -> Result<(), DbsError> {
        self.locks.remove(&source_id);
        Ok(())
    }

    fn iter_items<'a>(
        &'a self,
        _: &crate::storage::ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        Ok(Box::new(self.export_items.iter().cloned()))
    }
    fn iter_revisions<'a>(
        &'a self,
        _: &crate::storage::ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        Ok(Box::new(self.export_revisions.iter().cloned()))
    }
    fn iter_media_blobs<'a>(
        &'a self,
        _: &crate::storage::ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        Ok(Box::new(self.export_media_blobs.iter().cloned()))
    }
    fn item_counts(&self, source_id: i64) -> Result<(u64, u64, u64), DbsError> {
        Ok(*self.counts_by_source.get(&source_id).unwrap_or(&(0, 0, 0)))
    }
    fn browse_items(
        &self,
        _: &crate::storage::ExportQuery,
        _: Option<&str>,
        _: u32,
        _: u32,
    ) -> Result<(Vec<ItemRow>, u64), DbsError> {
        unimplemented!()
    }
    fn get_item(&self, _: i64) -> Result<Option<ItemRow>, DbsError> {
        unimplemented!()
    }
    fn get_media_blob(&self, _: i64) -> Result<Option<ItemRow>, DbsError> {
        unimplemented!()
    }
    fn metrics(&self) -> Result<ItemRow, DbsError> {
        unimplemented!()
    }
    fn integrity_check(&self) -> Result<String, DbsError> {
        Ok(self.integrity.clone())
    }
    fn maintain(&mut self, vacuum: bool) -> Result<ItemRow, DbsError> {
        let mut out = ItemRow::new();
        out.insert("path".to_string(), Value::from("test.db"));
        out.insert("wal_checkpointed".to_string(), Value::from(true));
        out.insert("optimized".to_string(), Value::from(true));
        out.insert("vacuumed".to_string(), Value::from(vacuum));
        out.insert("size_before".to_string(), Value::from(100u64));
        out.insert(
            "size_after".to_string(),
            Value::from(if vacuum { 80u64 } else { 100u64 }),
        );
        Ok(out)
    }
    fn prune_revisions(&mut self, source_id: i64, keep: u32) -> Result<u64, DbsError> {
        self.prune_revisions_calls.push((source_id, keep));
        Ok(self.prune_revisions_return)
    }
    fn vacuum_into(&self, _dest: &Path) -> Result<u64, DbsError> {
        self.vacuum_into_bytes
            .ok_or_else(|| DbsError::Storage("this backend does not support snapshots".to_string()))
    }
}

pub(super) fn fake_connector(
    type_name: &str,
    incremental: bool,
    full_enum: bool,
) -> RegisteredConnector {
    RegisteredConnector {
        type_: type_name.to_string(),
        plugin_id: format!("test:{type_name}"),
        dist_name: "test".to_string(),
        is_builtin: true,
        handshake: crate::registry::Handshake {
            type_: type_name.to_string(),
            core_api_version: crate::versioning::CURRENT_API_VERSION,
            schema_version: 1,
            capabilities: caps(incremental, full_enum),
            secret_keys: Vec::new(),
            item_kinds: vec!["item".to_string()],
            display_name: None,
            description: None,
            export_profile: None,
            auth_capture: None,
            volatile_fields: Vec::new(),
            pip_requirements: Vec::new(),
            needs_playwright_browser: false,
            config_schema: serde_json::Value::Null,
        },
        command: std::path::PathBuf::from("dbs-connector-test"),
        args: Vec::new(),
    }
}

pub(super) struct ScriptedRunner {
    pub(super) result: std::sync::Mutex<Result<ConnectorRunOutcome, String>>,
}

impl ScriptedRunner {
    pub(super) fn success(stats: BatchResult, items_seen: u64) -> Self {
        Self {
            result: std::sync::Mutex::new(Ok(ConnectorRunOutcome {
                status: RunStatus::Success,
                stats,
                items_seen,
                cursor_after: None,
                error: None,
                warnings: Vec::new(),
            })),
        }
    }
    pub(super) fn failing(msg: &str) -> Self {
        Self {
            result: std::sync::Mutex::new(Err(msg.to_string())),
        }
    }
}

impl ConnectorRunner for ScriptedRunner {
    fn run_connector(
        &self,
        _storage: &mut dyn Storage,
        _connector: &RegisteredConnector,
        _run_id: i64,
        _source_id: i64,
        _source_name: &str,
        _mode: &str,
        _cursor: Option<&Cursor>,
        _since: Option<DateTime<Utc>>,
        _limit: Option<u32>,
        _cancel: Option<&CancelToken>,
    ) -> Result<ConnectorRunOutcome, DbsError> {
        match &*crate::sync::lock(&self.result) {
            Ok(outcome) => Ok(outcome.clone()),
            Err(msg) => Err(DbsError::Connector(ConnectorError::Transient(msg.clone()))),
        }
    }
}

pub(super) fn restore_temp_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "dbs-service-restore-test-{label}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}
