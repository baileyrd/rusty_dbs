//! Restore, verify and maintain: bundle restore, integrity checks, revision pruning, vacuum and snapshots.
use std::collections::HashMap;
use std::path::Path;

use chrono::Utc;

use super::{run_status_str, BackupService};
use crate::crypto::{decrypt_file, is_encrypted, resolve_passphrase, DEFAULT_PASSPHRASE_ENV};
use crate::errors::DbsError;
use crate::models::{MaintenanceReport, RestoreReport, RunStatus, VerifyIssue, VerifyReport};
use crate::restore::{
    iter_export_rows, prepared_item_from_row, read_manifest, skipped_extras, verify_archive,
};
use crate::storage::migrations::SCHEMA_VERSION;
use crate::storage::{BatchResult, PreparedItem};

impl<'a> BackupService<'a> {
    /// Replays an export (archive zip or raw-bearing ndjson) into the
    /// DB. Mirrors the reference's `BackupService.restore`.
    ///
    /// Rows go through the same classified [`Storage::upsert_items`]
    /// path a live backup uses, carrying their stored `content_hash`
    /// verbatim, so a re-restore of the same bundle is a no-op
    /// ("unchanged"). Existing sources are never reconfigured — a
    /// source row is created only when missing (type from the bundle,
    /// empty config). Cursors are untouched: a freshly restored source
    /// simply does a full run on its next backup. Each restored source
    /// gets a `mode="restore"` entry in run history.
    ///
    /// An encrypted bundle is decrypted to a private temp file first —
    /// the passphrase comes from `secret_store` or the environment,
    /// never argv (see [`crate::crypto`]).
    pub fn restore(
        &mut self,
        path: &Path,
        dry_run: bool,
        secret_store: Option<&HashMap<String, String>>,
    ) -> Result<RestoreReport, DbsError> {
        if !path.is_file() {
            return Err(DbsError::Config(format!(
                "no such file: {}",
                path.display()
            )));
        }

        if is_encrypted(path) {
            let passphrase = resolve_passphrase(secret_store, DEFAULT_PASSPHRASE_ENV)?;
            let tmp_dir = std::env::temp_dir().join(format!(
                "dbs-restore-{}-{}",
                std::process::id(),
                Utc::now().timestamp_nanos_opt().unwrap_or_default()
            ));
            std::fs::create_dir_all(&tmp_dir)
                .map_err(|e| DbsError::Storage(format!("failed to create temp dir: {e}")))?;
            let plain = tmp_dir.join("bundle");
            let result = decrypt_file(path, &plain, &passphrase).and_then(|_| {
                self.restore(&plain, dry_run, secret_store)
                    .map(|mut report| {
                        report.path = path.display().to_string();
                        report
                    })
            });
            let _ = std::fs::remove_dir_all(&tmp_dir);
            return result;
        }

        let manifest = read_manifest(path)?;
        if manifest.is_some() {
            // A checksummed bundle is verified before a single row is
            // ingested; a corrupt or tampered bundle must never be
            // partially restored.
            let integrity = verify_archive(path)?;
            if !integrity.issues.is_empty() {
                return Err(DbsError::Config(format!(
                    "bundle failed integrity verification: {}",
                    integrity
                        .issues
                        .iter()
                        .take(5)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join("; ")
                )));
            }
        }
        if let Some(bundle_schema) = manifest
            .as_ref()
            .and_then(|m| m.get("db_schema_version"))
            .and_then(|v| v.as_i64())
        {
            if bundle_schema > SCHEMA_VERSION {
                return Err(DbsError::Config(format!(
                    "bundle was written by a newer dbs (db_schema_version {bundle_schema} > this build's {SCHEMA_VERSION}); upgrade dbs before restoring."
                )));
            }
        }

        let mut warnings: Vec<String> = Vec::new();
        let (revisions_skipped, media_skipped) = skipped_extras(manifest.as_ref());
        if revisions_skipped > 0 {
            warnings.push(format!(
                "{revisions_skipped} revision row(s) in the bundle were not restored (restore replays the latest item state only)"
            ));
        }
        if media_skipped > 0 {
            warnings.push(format!(
                "{media_skipped} media file(s) in the bundle were not restored"
            ));
        }

        let rows = iter_export_rows(path)?;

        let mut fetched: u64 = 0;
        let mut seen: HashMap<String, u64> = HashMap::new();
        let mut records: HashMap<String, crate::storage::SourceRecord> = HashMap::new();
        let mut runs: HashMap<String, i64> = HashMap::new();
        let mut buffers: HashMap<String, Vec<PreparedItem>> = HashMap::new();
        let mut stats: HashMap<String, BatchResult> = HashMap::new();

        for row in &rows {
            fetched += 1;
            let name = row
                .get("source")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string())
                .unwrap_or_default();
            if name.is_empty() {
                return Err(DbsError::Config(format!(
                    "{}: row {fetched} has no source name",
                    path.display()
                )));
            }
            let item = prepared_item_from_row(row, &format!("{}: row {fetched}", path.display()))?;
            *seen.entry(name.clone()).or_insert(0) += 1;
            if dry_run {
                continue;
            }
            if !records.contains_key(&name) {
                let existing = match self.storage.get_source(&name)? {
                    Some(r) => r,
                    None => {
                        let stype = row
                            .get("type")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown");
                        self.storage.upsert_source(
                            &name,
                            stype,
                            &format!("restored:{stype}"),
                            "{}",
                            1,
                        )?
                    }
                };
                let run_id =
                    self.storage
                        .begin_run(existing.id, &existing.plugin_id, "restore", None)?;
                records.insert(name.clone(), existing);
                runs.insert(name.clone(), run_id);
                buffers.insert(name.clone(), Vec::new());
                stats.insert(name.clone(), BatchResult::default());
            }
            let buf = buffers.entry(name.clone()).or_default();
            buf.push(item);
            if buf.len() >= 500 {
                let batch = std::mem::take(buf);
                let res =
                    self.storage
                        .upsert_items(records[&name].id, runs[&name], &batch, false, 0)?;
                stats.entry(name.clone()).or_default().merge(&res);
            }
        }

        for (name, batch) in buffers.iter_mut() {
            if batch.is_empty() {
                continue;
            }
            let res = self
                .storage
                .upsert_items(records[name].id, runs[name], batch, false, 0)?;
            stats.entry(name.clone()).or_default().merge(&res);
        }

        for (name, run_id) in &runs {
            self.storage.finish_run(
                *run_id,
                run_status_str(RunStatus::Success),
                &stats[name],
                *seen.get(name).unwrap_or(&0),
                None,
                None,
                &[],
            )?;
        }

        let mut totals = BatchResult::default();
        for st in stats.values() {
            totals.merge(st);
        }

        if let Some(expected) = manifest
            .as_ref()
            .and_then(|m| m.get("counts"))
            .and_then(|c| c.get("items"))
            .and_then(|v| v.as_u64())
        {
            if expected != fetched {
                warnings.push(format!(
                    "manifest says {expected} item(s) but the bundle held {fetched}"
                ));
            }
        }

        let mut sources: Vec<String> = seen.keys().cloned().collect();
        sources.sort();

        Ok(RestoreReport {
            path: path.display().to_string(),
            dry_run,
            sources,
            fetched,
            created: totals.created,
            updated: totals.updated,
            unchanged: totals.unchanged,
            deleted: totals.deleted,
            revisions_skipped,
            media_skipped,
            warnings,
        })
    }

    /// Integrity checks on the database and per-source state. Mirrors
    /// the reference's `BackupService.verify`.
    ///
    /// Archive-bundle checksum verification is a separate entry point
    /// ([`crate::restore::verify_archive`], #59) — the reference's CLI
    /// calls it directly for `dbs verify --archive` rather than through
    /// this method, and this port follows the same split.
    pub fn verify(&self, name: Option<&str>) -> Result<VerifyReport, DbsError> {
        let mut issues: Vec<VerifyIssue> = Vec::new();

        let integrity = self.storage.integrity_check()?;
        if integrity != "ok" {
            issues.push(VerifyIssue {
                source: "(database)".to_string(),
                kind: "integrity".to_string(),
                detail: integrity,
            });
        }

        let names: Vec<String> = match name {
            Some(n) => vec![n.to_string()],
            None => self.config.sources.keys().cloned().collect(),
        };
        for n in &names {
            let Some(source) = self.storage.get_source(n)? else {
                continue;
            };
            if let Err(e) = self.storage.load_cursor(source.id) {
                issues.push(VerifyIssue {
                    source: n.clone(),
                    kind: "cursor".to_string(),
                    detail: format!("unparseable cursor: {e}"),
                });
            }
            for run in self.storage.recent_runs(Some(source.id), 50)? {
                if run.get("status").and_then(|v| v.as_str()) == Some("running") {
                    let run_id = run.get("id").and_then(|v| v.as_i64()).unwrap_or_default();
                    issues.push(VerifyIssue {
                        source: n.clone(),
                        kind: "orphan_run".to_string(),
                        detail: format!("run {run_id} stuck 'running'"),
                    });
                }
            }
        }

        Ok(VerifyReport {
            ok: issues.is_empty(),
            issues,
        })
    }

    /// Database housekeeping: flush the WAL, refresh planner
    /// statistics, optionally compact (`vacuum`) and write a
    /// consistent single-file snapshot (`snapshot` — safe to copy
    /// off-machine, unlike a raw copy of a live WAL-mode database
    /// file, which misses the `-wal` sidecar). Mirrors the
    /// reference's `BackupService.maintain`.
    ///
    /// Revision retention runs first, so a `vacuum` in the same pass
    /// reclaims the pages it frees: every source with a positive
    /// `keep_revisions` gets [`Storage::prune_revisions`] before
    /// [`Storage::maintain`] runs.
    pub fn maintain(
        &mut self,
        vacuum: bool,
        snapshot: Option<&Path>,
    ) -> Result<MaintenanceReport, DbsError> {
        let mut revisions_pruned: u64 = 0;
        for (name, sc) in &self.config.sources {
            if sc.keep_revisions == 0 {
                continue;
            }
            if let Some(source) = self.storage.get_source(name)? {
                revisions_pruned += self.storage.prune_revisions(source.id, sc.keep_revisions)?;
            }
        }

        let stats = self.storage.maintain(vacuum)?;
        let database = stats
            .get("path")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let wal_checkpointed = stats
            .get("wal_checkpointed")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let optimized = stats
            .get("optimized")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let vacuumed = stats
            .get("vacuumed")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let size_before = stats
            .get("size_before")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let size_after = stats
            .get("size_after")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);

        let mut snapshot_path = None;
        let mut snapshot_bytes = None;
        if let Some(dest) = snapshot {
            let bytes = self.storage.vacuum_into(dest)?;
            snapshot_path = Some(dest.display().to_string());
            snapshot_bytes = Some(bytes);
        }

        Ok(MaintenanceReport {
            database,
            wal_checkpointed,
            optimized,
            vacuumed,
            size_before,
            size_after,
            snapshot_path,
            snapshot_bytes,
            revisions_pruned,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;

    use crate::registry::ConnectorRegistry;

    use crate::service::test_support::*;
    use crate::service::BackupService;
    use crate::storage::migrations::SCHEMA_VERSION;
    use crate::storage::{BatchResult, Storage};

    fn restore_item_row(external_id: &str, source: &str, content_hash: &str) -> serde_json::Value {
        serde_json::json!({
            "source": source,
            "external_id": external_id,
            "item_kind": "bookmark",
            "title": "hello",
            "content_hash": content_hash,
            "raw": {"a": 1},
        })
    }

    fn write_ndjson_bundle(path: &std::path::Path, rows: &[serde_json::Value]) {
        use std::io::Write;
        let mut file = std::fs::File::create(path).unwrap();
        for row in rows {
            writeln!(file, "{}", serde_json::to_string(row).unwrap()).unwrap();
        }
    }

    fn write_archive_bundle(
        path: &std::path::Path,
        rows: &[serde_json::Value],
        manifest_extra: serde_json::Value,
        tamper_checksum: bool,
    ) {
        use sha2::{Digest, Sha256};
        use std::io::Write;
        use zip::write::SimpleFileOptions;
        use zip::{CompressionMethod, ZipWriter};

        let file = std::fs::File::create(path).unwrap();
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        let mut zf = ZipWriter::new(file);
        let mut text = String::new();
        for row in rows {
            text.push_str(&serde_json::to_string(row).unwrap());
            text.push('\n');
        }
        zf.start_file("items/raindrop.ndjson", options).unwrap();
        zf.write_all(text.as_bytes()).unwrap();

        let mut hasher = Sha256::new();
        hasher.update(text.as_bytes());
        let digest = if tamper_checksum {
            "0".repeat(64)
        } else {
            format!("{:x}", hasher.finalize())
        };
        let mut manifest = manifest_extra;
        manifest["checksums"] = serde_json::json!({"items/raindrop.ndjson": digest});
        zf.start_file("manifest.json", options).unwrap();
        zf.write_all(serde_json::to_vec_pretty(&manifest).unwrap().as_slice())
            .unwrap();
        zf.finish().unwrap();
    }

    #[test]
    fn restore_happy_path_creates_a_source_and_upserts_items() {
        let dir = restore_temp_dir("happy-path");
        let path = dir.join("export.ndjson");
        write_ndjson_bundle(
            &path,
            &[
                restore_item_row("e1", "raindrop", "h1"),
                restore_item_row("e2", "raindrop", "h2"),
            ],
        );

        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let report = service.restore(&path, false, None).unwrap();
        assert_eq!(report.fetched, 2);
        assert_eq!(report.created, 2);
        assert_eq!(report.sources, vec!["raindrop".to_string()]);
        assert!(!report.dry_run);
        assert!(storage.sources.contains_key("raindrop"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restore_dry_run_reports_without_writing() {
        let dir = restore_temp_dir("dry-run");
        let path = dir.join("export.ndjson");
        write_ndjson_bundle(&path, &[restore_item_row("e1", "raindrop", "h1")]);

        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let report = service.restore(&path, true, None).unwrap();
        assert!(report.dry_run);
        assert_eq!(report.fetched, 1);
        assert_eq!(report.created, 0);
        assert!(storage.sources.is_empty());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restore_rejects_a_bundle_with_a_newer_schema_version() {
        let dir = restore_temp_dir("schema-mismatch");
        let path = dir.join("bundle.zip");
        write_archive_bundle(
            &path,
            &[restore_item_row("e1", "raindrop", "h1")],
            serde_json::json!({"db_schema_version": SCHEMA_VERSION + 1}),
            false,
        );

        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.restore(&path, false, None).unwrap_err();
        assert!(err.to_string().contains("newer dbs"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restore_rejects_a_corrupt_checksum_archive() {
        let dir = restore_temp_dir("corrupt-checksum");
        let path = dir.join("bundle.zip");
        write_archive_bundle(
            &path,
            &[restore_item_row("e1", "raindrop", "h1")],
            serde_json::json!({"db_schema_version": 1}),
            true,
        );

        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.restore(&path, false, None).unwrap_err();
        assert!(err.to_string().contains("integrity verification"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restore_decrypts_an_encrypted_bundle_before_restoring() {
        use crate::crypto::EncryptingWriter;
        use std::io::Write;

        let dir = restore_temp_dir("encrypted");
        let path = dir.join("export.ndjson.enc");
        let row = restore_item_row("e1", "raindrop", "h1");
        let mut text = serde_json::to_string(&row).unwrap();
        text.push('\n');
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = EncryptingWriter::new(file, "hunter2").unwrap();
        writer.write_all(text.as_bytes()).unwrap();
        writer.finish().unwrap();

        let mut secret_store = HashMap::new();
        secret_store.insert(
            crate::crypto::DEFAULT_PASSPHRASE_ENV.to_string(),
            "hunter2".to_string(),
        );

        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);

        let report = service.restore(&path, false, Some(&secret_store)).unwrap();
        assert_eq!(report.fetched, 1);
        assert_eq!(report.created, 1);
        // The reported path is the file the caller named, not the temp
        // plaintext used internally to decrypt it.
        assert_eq!(report.path, path.display().to_string());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restore_errors_for_a_missing_file() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let err = service
            .restore(
                std::path::Path::new("/no/such/dbs-restore-fixture"),
                false,
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("no such file"));
    }

    #[test]
    fn verify_reports_ok_for_a_clean_database_with_no_sources() {
        let mut storage = FakeStorage {
            integrity: "ok".to_string(),
            ..Default::default()
        };
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(None).unwrap();
        assert!(report.ok);
        assert!(report.issues.is_empty());
    }

    #[test]
    fn verify_flags_a_corrupted_database() {
        let mut storage = FakeStorage {
            integrity: "database disk image is malformed".to_string(),
            ..Default::default()
        };
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(None).unwrap();
        assert!(!report.ok);
        assert_eq!(report.issues.len(), 1);
        assert_eq!(report.issues[0].source, "(database)");
        assert_eq!(report.issues[0].kind, "integrity");
        assert_eq!(report.issues[0].detail, "database disk image is malformed");
    }

    #[test]
    fn verify_flags_an_unparseable_cursor() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage {
            integrity: "ok".to_string(),
            ..Default::default()
        };
        storage
            .upsert_source("a", "raindrop", "raindrop", "{}", 1)
            .unwrap();
        storage.unparseable_cursor = Some(1);
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(Some("a")).unwrap();
        assert!(!report.ok);
        assert_eq!(report.issues[0].source, "a");
        assert_eq!(report.issues[0].kind, "cursor");
    }

    #[test]
    fn verify_flags_an_orphaned_running_run() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage {
            integrity: "ok".to_string(),
            ..Default::default()
        };
        let source = storage
            .upsert_source("a", "raindrop", "raindrop", "{}", 1)
            .unwrap();
        storage
            .begin_run(source.id, "raindrop", "incremental", None)
            .unwrap();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(Some("a")).unwrap();
        assert!(!report.ok);
        assert_eq!(report.issues[0].source, "a");
        assert_eq!(report.issues[0].kind, "orphan_run");
        assert!(report.issues[0].detail.contains("stuck 'running'"));
    }

    #[test]
    fn verify_skips_a_name_that_does_not_match_any_source() {
        let mut storage = FakeStorage {
            integrity: "ok".to_string(),
            ..Default::default()
        };
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(Some("missing")).unwrap();
        assert!(report.ok);
    }

    #[test]
    fn maintain_with_no_sources_skips_pruning_and_reports_storages_stats() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.maintain(false, None).unwrap();
        assert_eq!(report.revisions_pruned, 0);
        assert_eq!(report.database, "test.db");
        assert!(report.wal_checkpointed);
        assert!(!report.vacuumed);
        assert_eq!(report.size_before, 100);
        assert_eq!(report.size_after, 100);
        assert!(report.snapshot_path.is_none());
    }

    #[test]
    fn maintain_vacuum_true_is_threaded_through_to_storage_and_reflected_in_the_report() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.maintain(true, None).unwrap();
        assert!(report.vacuumed);
        assert_eq!(report.size_after, 80);
    }

    #[test]
    fn maintain_prunes_revisions_only_for_sources_with_a_positive_keep_revisions() {
        let mut sources = HashMap::new();
        let mut with_retention = test_source_config("a", "raindrop");
        with_retention.keep_revisions = 5;
        sources.insert("a".to_string(), with_retention);
        sources.insert("b".to_string(), test_source_config("b", "raindrop")); // keep_revisions: 0
        let mut storage = FakeStorage {
            prune_revisions_return: 3,
            ..Default::default()
        };
        storage
            .upsert_source("a", "raindrop", "raindrop", "{}", 1)
            .unwrap();
        storage
            .upsert_source("b", "raindrop", "raindrop", "{}", 1)
            .unwrap();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.maintain(false, None).unwrap();
        assert_eq!(report.revisions_pruned, 3);
        assert_eq!(storage.prune_revisions_calls.len(), 1);
        assert_eq!(storage.prune_revisions_calls[0].1, 5); // "a"'s keep_revisions
    }

    #[test]
    fn maintain_snapshot_calls_vacuum_into_and_reports_its_path_and_bytes() {
        let mut storage = FakeStorage {
            vacuum_into_bytes: Some(4096),
            ..Default::default()
        };
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let snapshot = Path::new("/tmp/snap.db");
        let report = service.maintain(false, Some(snapshot)).unwrap();
        assert_eq!(report.snapshot_bytes, Some(4096));
        assert_eq!(report.snapshot_path.as_deref(), Some("/tmp/snap.db"));
    }

    #[test]
    fn maintain_snapshot_propagates_a_vacuum_into_error() {
        let mut storage = FakeStorage::default(); // vacuum_into_bytes: None -> errors
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let mut service = BackupService::new(&mut storage, &config, &registry, &runner);
        let err = service
            .maintain(false, Some(Path::new("/tmp/snap.db")))
            .unwrap_err();
        assert!(err.to_string().contains("does not support snapshots"));
    }
}
