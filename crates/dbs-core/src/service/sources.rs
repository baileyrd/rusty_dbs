//! Source configuration edits (add/remove/enable) and capture-target / YouTube selection helpers.
use std::collections::HashMap;
use std::io::Write;

use serde_json::Value;

use super::BackupService;
use crate::capabilities::AuthCapture;
use crate::errors::{ConnectorLoadError, DbsError};
use crate::registry::RegisteredConnector;
use crate::storage::{ExportQuery, ItemRow};

/// Escapes `s` for embedding inside a double-quoted TOML basic string.
pub(super) fn escape_toml_string(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}

/// Formats `s` as a TOML key for [`BackupService::add_source`]: a bare
/// identifier when every character is a valid TOML bare-key character
/// (`A-Za-z0-9_-`), otherwise a properly escaped quoted string. A quoted
/// key's content can never be misparsed as closing the enclosing
/// `[section]` header or starting a new `key = value` line, no matter
/// what characters it contains — the key that made this necessary:
/// `add_source`'s `name` and each `options` key both come from an
/// untrusted caller (`POST /api/sources`, `dbs sources add --set`) and
/// are appended verbatim into the live config file.
pub(super) fn toml_key(s: &str) -> String {
    if !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        s.to_string()
    } else {
        format!("\"{}\"", escape_toml_string(s))
    }
}

/// Serializes a JSON value back to a TOML literal, for
/// [`BackupService::add_source`] appending `--set key=value` pairs to
/// the config file. Mirrors the reference's `_toml_value`.
pub(super) fn toml_value(value: &Value) -> String {
    match value {
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(toml_value).collect::<Vec<_>>().join(", ")
        ),
        Value::Null => "\"\"".to_string(),
        other => {
            let text = other
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| other.to_string());
            format!("\"{}\"", escape_toml_string(&text))
        }
    }
}

/// Parses `path`'s current contents as an editable, format-preserving
/// TOML document — the read half of [`BackupService::remove_source`]/
/// [`BackupService::set_source_enabled`]'s "modify one block in place,
/// touch nothing else" contract.
pub(super) fn read_config_document(
    path: &std::path::Path,
) -> Result<toml_edit::DocumentMut, DbsError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| DbsError::Storage(format!("failed to read config file: {e}")))?;
    text.parse::<toml_edit::DocumentMut>()
        .map_err(|e| DbsError::Config(format!("config file is not valid TOML: {e}")))
}

/// Writes an edited document back to `path`. Paired with
/// [`read_config_document`].
pub(super) fn write_config_document(
    path: &std::path::Path,
    doc: &toml_edit::DocumentMut,
) -> Result<(), DbsError> {
    std::fs::write(path, doc.to_string())
        .map_err(|e| DbsError::Storage(format!("failed to write config file: {e}")))
}

impl<'a> BackupService<'a> {
    /// Resolves a `dbs capture TARGET` argument: first as a connector
    /// type directly, then (if that doesn't resolve) as a configured
    /// source name whose own connector type is looked up. Mirrors the
    /// reference's target resolution in the `capture` command. Errors
    /// if neither resolves, or if the resolved connector declares no
    /// [`AuthCapture`] (nothing to interactively capture — e.g. a
    /// connector authenticated purely by an API token).
    pub fn resolve_capture_target(
        &self,
        target: &str,
    ) -> Result<(RegisteredConnector, AuthCapture), DbsError> {
        let rc = match self.registry.get(target) {
            Some(rc) => rc.clone(),
            None => {
                let sc = self.config.sources.get(target).ok_or_else(|| {
                    DbsError::Config(format!("no such connector or source: {target:?}"))
                })?;
                self.registry
                    .get(&sc.type_)
                    .cloned()
                    .ok_or_else(|| DbsError::Load(ConnectorLoadError::NotFound(sc.type_.clone())))?
            }
        };
        let spec = rc.handshake.auth_capture.clone().ok_or_else(|| {
            DbsError::Config(format!("{target:?} has no interactive auth capture"))
        })?;
        Ok((rc, spec))
    }

    /// Selects candidate YouTube videos from the backup database for
    /// `dbs research youtube-backup`, mirroring the reference's
    /// `research/from_backup.py::videos_from_rows`: queries already
    /// backed-up items of kind `"video"` (optionally restricted to
    /// `sources` by name), keeps only rows from `youtube`-type sources
    /// with a parseable id in `raw`, optionally filters by
    /// `raw.list_label` (`lists`, e.g. `watch-later`/`liked`/
    /// `playlist:Music`), collapses the same video saved under
    /// multiple lists to one row (first-seen-wins), then truncates to
    /// `limit`.
    ///
    /// Returns full [`ItemRow`]s rather than a narrower video model —
    /// the NotebookLM synthesis step that would need one doesn't exist
    /// in this port yet (see gap-analysis.md's Research subsystem
    /// row).
    pub fn select_youtube_backup_videos(
        &self,
        sources: Option<&[String]>,
        lists: Option<&[String]>,
        limit: Option<usize>,
    ) -> Result<Vec<ItemRow>, DbsError> {
        let query = ExportQuery {
            sources: sources.map(|s| s.to_vec()),
            item_types: Some(vec!["video".to_string()]),
            ..Default::default()
        };
        let rows = self.storage.iter_items(&query)?;
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for row in rows {
            if row.get("type").and_then(Value::as_str) != Some("youtube") {
                continue;
            }
            let Some(raw) = row.get("raw").and_then(Value::as_object) else {
                continue;
            };
            let vid = raw.get("id").and_then(Value::as_str).unwrap_or("").trim();
            if vid.is_empty() {
                continue;
            }
            if let Some(lists) = lists {
                let list_label = raw.get("list_label").and_then(Value::as_str);
                if !list_label.is_some_and(|l| lists.iter().any(|x| x == l)) {
                    continue;
                }
            }
            if !seen.insert(vid.to_string()) {
                continue;
            }
            out.push(row);
            if let Some(limit) = limit {
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// Validates `name`/`type_` (name not already configured, `type_`
    /// resolvable in the registry) and, if `self.config.source_path` is
    /// set, appends a `[sources.NAME]` block to that file. Mirrors the
    /// reference's `add_source` — minus the Pydantic option validation
    /// [`Self::check_sources`]'s doc-comment explains isn't available
    /// here; `options` are written through verbatim.
    ///
    /// Does **not** update `self.config` in memory (unlike the
    /// reference) — `BackupService` only borrows its `Config`
    /// (`&'a Config`, not owned), and the CLI's short-lived process
    /// re-reads the file on its next invocation anyway, so there's
    /// nothing in-process left to keep in sync.
    pub fn add_source(
        &self,
        name: &str,
        type_: &str,
        options: &HashMap<String, Value>,
        store_media: bool,
        max_media_mb: u32,
        requires_vpn: bool,
    ) -> Result<(), DbsError> {
        if self.config.sources.contains_key(name) {
            return Err(DbsError::Config(format!(
                "source {name:?} already exists in config"
            )));
        }
        self.registry
            .get(type_)
            .ok_or_else(|| DbsError::Load(ConnectorLoadError::NotFound(type_.to_string())))?;

        let Some(path) = &self.config.source_path else {
            return Err(DbsError::Config(
                "no config file to append the new source to".to_string(),
            ));
        };
        let mut block = format!(
            "\n[sources.{}]\ntype = \"{}\"\nenabled = true\n",
            toml_key(name),
            escape_toml_string(type_)
        );
        if store_media {
            block.push_str("store_media = true\n");
            if max_media_mb > 0 {
                block.push_str(&format!("max_media_mb = {max_media_mb}\n"));
            }
        }
        if requires_vpn {
            block.push_str("requires_vpn = true\n");
        }
        let mut option_keys: Vec<&String> = options.keys().collect();
        option_keys.sort();
        for key in option_keys {
            block.push_str(&format!(
                "{} = {}\n",
                toml_key(key),
                toml_value(&options[key])
            ));
        }

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .map_err(|e| DbsError::Storage(format!("failed to open config file: {e}")))?;
        file.write_all(block.as_bytes())
            .map_err(|e| DbsError::Storage(format!("failed to append source to config: {e}")))?;
        Ok(())
    }

    /// Deletes an existing `[sources.NAME]` block from the config file
    /// entirely, in place - format-preserving via `toml_edit`, so every
    /// other source's comments/layout are left byte-identical (unlike
    /// [`Self::add_source`]'s plain append, an in-place removal has to
    /// parse the file to find the right block; re-serializing through
    /// `toml::Value` instead would silently drop every comment in the
    /// file, and this file is meant to carry them - see `dbs init`'s
    /// generated example). Deliberately does **not** touch this
    /// source's history in the database: the backed-up items stay
    /// (`browse`/`export` keep working), they simply stop being backed
    /// up until the source is re-added under the same name. Like
    /// [`Self::add_source`], does not update `self.config` in memory.
    pub fn remove_source(&self, name: &str) -> Result<(), DbsError> {
        if !self.config.sources.contains_key(name) {
            return Err(DbsError::Config(format!(
                "source {name:?} is not configured"
            )));
        }
        let Some(path) = &self.config.source_path else {
            return Err(DbsError::Config(
                "no config file to remove the source from".to_string(),
            ));
        };
        let mut doc = read_config_document(path)?;
        let removed = doc
            .get_mut("sources")
            .and_then(|s| s.as_table_like_mut())
            .is_some_and(|sources| sources.remove(name).is_some());
        if !removed {
            return Err(DbsError::Config(format!(
                "source {name:?} not found in the config file's [sources] table"
            )));
        }
        write_config_document(path, &doc)
    }

    /// Flips an existing source's `enabled` flag in place - format-
    /// preserving, like [`Self::remove_source`]. `backup_source` and
    /// `backup_all` already skip a source whose `enabled` is `false`
    /// (see the `backup_all_only_due_includes_every_never_run_source`-
    /// adjacent tests below), so setting this to `false` is a
    /// non-destructive pause: the source's config and every already
    /// backed-up item stay exactly as they are, and re-enabling it
    /// resumes incrementally from its last checkpoint. Like
    /// [`Self::add_source`], does not update `self.config` in memory.
    pub fn set_source_enabled(&self, name: &str, enabled: bool) -> Result<(), DbsError> {
        if !self.config.sources.contains_key(name) {
            return Err(DbsError::Config(format!(
                "source {name:?} is not configured"
            )));
        }
        let Some(path) = &self.config.source_path else {
            return Err(DbsError::Config("no config file to update".to_string()));
        };
        let mut doc = read_config_document(path)?;
        let source = doc
            .get_mut("sources")
            .and_then(|s| s.as_table_like_mut())
            .and_then(|sources| sources.get_mut(name))
            .and_then(|s| s.as_table_like_mut())
            .ok_or_else(|| {
                DbsError::Config(format!(
                    "source {name:?} not found in the config file's [sources] table"
                ))
            })?;
        source.insert("enabled", toml_edit::value(enabled));
        write_config_document(path, &doc)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::Utc;
    use serde_json::Value;

    use crate::errors::DbsError;

    use crate::registry::{ConnectorRegistry, RegisteredConnector};

    use crate::service::test_support::*;
    use crate::service::BackupService;

    use crate::storage::{BatchResult, PreparedItem, Storage};
    use crate::timeutil::iso_z;

    #[test]
    fn add_source_appends_a_toml_block_for_a_registered_type() {
        let dir = restore_temp_dir("add-source");
        let config_path = dir.join("dbs.toml");
        std::fs::write(&config_path, "[dbs]\ndatabase = \"dbs.sqlite3\"\n").unwrap();

        let mut storage = FakeStorage::default();
        let mut config = test_config(HashMap::new());
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let mut options = HashMap::new();
        options.insert("collection".to_string(), serde_json::Value::from("123"));
        service
            .add_source("a", "raindrop", &options, false, 0, false)
            .unwrap();

        let text = std::fs::read_to_string(&config_path).unwrap();
        assert!(text.contains("[sources.a]"), "{text}");
        assert!(text.contains("type = \"raindrop\""), "{text}");
        assert!(text.contains("collection = \"123\""), "{text}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn add_source_quotes_and_escapes_a_name_that_would_otherwise_break_out_of_its_toml_header() {
        let dir = restore_temp_dir("add-source-injection");
        let config_path = dir.join("dbs.toml");
        std::fs::write(&config_path, "[dbs]\ndatabase = \"dbs.sqlite3\"\n").unwrap();

        let mut storage = FakeStorage::default();
        let mut config = test_config(HashMap::new());
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let malicious_name = "x]\nrogue_key = \"pwned\"\n[sources.y";
        service
            .add_source(malicious_name, "raindrop", &HashMap::new(), false, 0, false)
            .unwrap();

        let text = std::fs::read_to_string(&config_path).unwrap();
        // The attacker string must never appear as a raw, unescaped table
        // header or a bare `rogue_key = ...` line of its own.
        assert!(!text.contains("[sources.x]"), "{text}");
        assert!(!text.contains("\nrogue_key ="), "{text}");
        assert!(!text.contains("\n[sources.y]"), "{text}");

        // Re-parsing the file must recover exactly one source, under the
        // exact (unmangled) name, with no injected top-level keys.
        let parsed = crate::config::load_config(&config_path).unwrap();
        assert_eq!(parsed.sources.len(), 1);
        assert!(parsed.sources.contains_key(malicious_name), "{text}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn add_source_quotes_an_option_key_that_would_otherwise_start_a_new_toml_line() {
        let dir = restore_temp_dir("add-source-option-injection");
        let config_path = dir.join("dbs.toml");
        std::fs::write(&config_path, "[dbs]\ndatabase = \"dbs.sqlite3\"\n").unwrap();

        let mut storage = FakeStorage::default();
        let mut config = test_config(HashMap::new());
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let mut options = HashMap::new();
        let malicious_key = "x\"\nrogue_key = \"pwned";
        options.insert(malicious_key.to_string(), serde_json::Value::from("v"));
        service
            .add_source("a", "raindrop", &options, false, 0, false)
            .unwrap();

        let text = std::fs::read_to_string(&config_path).unwrap();
        assert!(!text.contains("\nrogue_key ="), "{text}");

        let parsed = crate::config::load_config(&config_path).unwrap();
        let source = &parsed.sources["a"];
        assert_eq!(
            source.options.get(malicious_key).and_then(|v| v.as_str()),
            Some("v")
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn add_source_rejects_an_unregistered_connector_type_without_touching_the_file() {
        let dir = restore_temp_dir("add-source-bad-type");
        let config_path = dir.join("dbs.toml");
        std::fs::write(&config_path, "[dbs]\ndatabase = \"dbs.sqlite3\"\n").unwrap();
        let before = std::fs::read_to_string(&config_path).unwrap();

        let mut storage = FakeStorage::default();
        let mut config = test_config(HashMap::new());
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service
            .add_source("a", "raindrop", &HashMap::new(), false, 0, false)
            .unwrap_err();
        assert!(matches!(
            err,
            DbsError::Load(crate::errors::ConnectorLoadError::NotFound(_))
        ));
        assert_eq!(std::fs::read_to_string(&config_path).unwrap(), before);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn add_source_rejects_a_name_that_already_exists() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service
            .add_source("a", "raindrop", &HashMap::new(), false, 0, false)
            .unwrap_err();
        assert!(err.to_string().contains("already exists"));
    }

    #[test]
    fn remove_source_deletes_the_block_and_preserves_every_other_sources_formatting() {
        let dir = restore_temp_dir("remove-source");
        let config_path = dir.join("dbs.toml");
        std::fs::write(
            &config_path,
            "[dbs]\ndatabase = \"dbs.sqlite3\"\n\n\
             # A hand-written comment explaining source b.\n\
             [sources.b]\n\
             type = \"raindrop\"\n\
             enabled = true\n\
             page_size = 25 # inline comment\n\n\
             [sources.a]\n\
             type = \"raindrop\"\n\
             enabled = true\n",
        )
        .unwrap();

        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        sources.insert("b".to_string(), test_source_config("b", "raindrop"));
        let mut storage = FakeStorage::default();
        let mut config = test_config(sources);
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        service.remove_source("a").unwrap();

        let text = std::fs::read_to_string(&config_path).unwrap();
        assert!(!text.contains("[sources.a]"), "{text}");
        // b's block, comment, and inline comment survive byte-for-byte.
        assert!(
            text.contains(
                "# A hand-written comment explaining source b.\n\
                 [sources.b]\n\
                 type = \"raindrop\"\n\
                 enabled = true\n\
                 page_size = 25 # inline comment\n"
            ),
            "{text}"
        );

        let parsed = crate::config::load_config(&config_path).unwrap();
        assert!(!parsed.sources.contains_key("a"));
        assert!(parsed.sources.contains_key("b"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn remove_source_rejects_a_name_that_is_not_configured() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.remove_source("missing").unwrap_err();
        assert!(matches!(err, DbsError::Config(_)));
    }

    #[test]
    fn set_source_enabled_flips_an_existing_flag_without_touching_other_keys() {
        let dir = restore_temp_dir("set-source-enabled");
        let config_path = dir.join("dbs.toml");
        std::fs::write(
            &config_path,
            "[dbs]\ndatabase = \"dbs.sqlite3\"\n\n\
             [sources.a]\n\
             type = \"raindrop\"\n\
             enabled = true\n\
             page_size = 25\n",
        )
        .unwrap();

        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let mut config = test_config(sources);
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        service.set_source_enabled("a", false).unwrap();

        let parsed = crate::config::load_config(&config_path).unwrap();
        assert!(!parsed.sources["a"].enabled);
        assert_eq!(
            parsed.sources["a"]
                .options
                .get("page_size")
                .and_then(|v| v.as_integer()),
            Some(25)
        );

        service.set_source_enabled("a", true).unwrap();
        let parsed = crate::config::load_config(&config_path).unwrap();
        assert!(parsed.sources["a"].enabled);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn set_source_enabled_inserts_the_key_when_the_block_never_had_one() {
        let dir = restore_temp_dir("set-source-enabled-missing-key");
        let config_path = dir.join("dbs.toml");
        // No `enabled` line at all - the config loader's own default
        // (`enabled` absent = true) is what a hand-written minimal block
        // relies on; disabling it must add the key, not error.
        std::fs::write(
            &config_path,
            "[dbs]\ndatabase = \"dbs.sqlite3\"\n\n[sources.a]\ntype = \"raindrop\"\n",
        )
        .unwrap();

        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let mut config = test_config(sources);
        config.source_path = Some(config_path.clone());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        service.set_source_enabled("a", false).unwrap();

        let parsed = crate::config::load_config(&config_path).unwrap();
        assert!(!parsed.sources["a"].enabled);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn set_source_enabled_rejects_a_name_that_is_not_configured() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.set_source_enabled("missing", false).unwrap_err();
        assert!(matches!(err, DbsError::Config(_)));
    }

    fn fake_connector_with_auth_capture(type_name: &str, kind: &str) -> RegisteredConnector {
        let mut rc = fake_connector(type_name, true, true);
        rc.handshake.auth_capture = Some(crate::capabilities::AuthCapture {
            kind: kind.to_string(),
            ..Default::default()
        });
        rc
    }

    #[test]
    fn resolve_capture_target_finds_a_connector_type_directly() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([fake_connector_with_auth_capture(
            "reddit",
            "browser_cookies",
        )]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let (rc, spec) = service.resolve_capture_target("reddit").unwrap();
        assert_eq!(rc.type_, "reddit");
        assert_eq!(spec.kind, "browser_cookies");
    }

    #[test]
    fn resolve_capture_target_falls_back_to_a_configured_source_name() {
        let mut sources = HashMap::new();
        sources.insert(
            "my-reddit".to_string(),
            test_source_config("my-reddit", "reddit"),
        );
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([fake_connector_with_auth_capture(
            "reddit",
            "browser_session",
        )]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let (rc, spec) = service.resolve_capture_target("my-reddit").unwrap();
        assert_eq!(rc.type_, "reddit");
        assert_eq!(spec.kind, "browser_session");
    }

    #[test]
    fn resolve_capture_target_errors_when_neither_a_connector_nor_source_matches() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.resolve_capture_target("nonexistent").unwrap_err();
        assert!(err.to_string().contains("no such connector or source"));
    }

    #[test]
    fn resolve_capture_target_errors_when_the_sources_connector_type_is_unregistered() {
        let mut sources = HashMap::new();
        sources.insert("a".to_string(), test_source_config("a", "raindrop"));
        let mut storage = FakeStorage::default();
        let config = test_config(sources);
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.resolve_capture_target("a").unwrap_err();
        assert!(matches!(
            err,
            DbsError::Load(crate::errors::ConnectorLoadError::NotFound(_))
        ));
    }

    #[test]
    fn resolve_capture_target_errors_when_the_connector_has_no_auth_capture() {
        let mut storage = FakeStorage::default();
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([fake_connector("raindrop", true, true)]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let err = service.resolve_capture_target("raindrop").unwrap_err();
        assert!(err.to_string().contains("no interactive auth capture"));
    }

    fn seed_video_item(
        storage: &mut crate::storage::sqlite_storage::SqliteStorage,
        source: &str,
        source_type: &str,
        external_id: &str,
        video_id: &str,
        list_label: Option<&str>,
    ) {
        let existing = storage
            .upsert_source(source, source_type, source_type, "{}", 1)
            .unwrap();
        let run_id = storage
            .begin_run(existing.id, source_type, "full", None)
            .unwrap();
        let mut raw = serde_json::Map::new();
        raw.insert("id".to_string(), Value::from(video_id));
        if let Some(label) = list_label {
            raw.insert("list_label".to_string(), Value::from(label));
        }
        let item = PreparedItem {
            external_id: external_id.to_string(),
            item_kind: "video".to_string(),
            title: Some(format!("video {video_id}")),
            url: Some(format!("https://www.youtube.com/watch?v={video_id}")),
            body: None,
            tags: vec![],
            item_created_at: Some(iso_z(Utc::now())),
            item_updated_at: Some(iso_z(Utc::now())),
            content_hash: format!("hash-{external_id}"),
            raw_json: serde_json::to_string(&Value::Object(raw)).unwrap(),
            deleted: false,
            media: Vec::new(),
        };
        storage
            .upsert_items(existing.id, run_id, &[item], false, 0)
            .unwrap();
        storage
            .finish_run(
                run_id,
                "success",
                &BatchResult::default(),
                1,
                None,
                None,
                &[],
            )
            .unwrap();
    }

    fn open_test_storage() -> crate::storage::sqlite_storage::SqliteStorage {
        let mut storage = crate::storage::sqlite_storage::SqliteStorage::open(":memory:").unwrap();
        storage.migrate().unwrap();
        storage
    }

    #[test]
    fn select_youtube_backup_videos_keeps_only_youtube_type_sources() {
        let mut storage = open_test_storage();
        seed_video_item(&mut storage, "yt", "youtube", "yt:v1", "v1", None);
        seed_video_item(&mut storage, "rd", "raindrop", "rd:v2", "v2", None);
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let videos = service
            .select_youtube_backup_videos(None, None, None)
            .unwrap();
        assert_eq!(videos.len(), 1);
        assert_eq!(videos[0]["raw"]["id"], Value::from("v1"));
    }

    #[test]
    fn select_youtube_backup_videos_dedups_the_same_video_across_lists() {
        let mut storage = open_test_storage();
        seed_video_item(
            &mut storage,
            "yt",
            "youtube",
            "yt:watch-later:v1",
            "v1",
            Some("watch-later"),
        );
        seed_video_item(
            &mut storage,
            "yt",
            "youtube",
            "yt:liked:v1",
            "v1",
            Some("liked"),
        );
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let videos = service
            .select_youtube_backup_videos(None, None, None)
            .unwrap();
        assert_eq!(videos.len(), 1);
    }

    #[test]
    fn select_youtube_backup_videos_filters_by_list_label() {
        let mut storage = open_test_storage();
        seed_video_item(
            &mut storage,
            "yt",
            "youtube",
            "yt:watch-later:v1",
            "v1",
            Some("watch-later"),
        );
        seed_video_item(
            &mut storage,
            "yt",
            "youtube",
            "yt:liked:v2",
            "v2",
            Some("liked"),
        );
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let lists = vec!["liked".to_string()];
        let videos = service
            .select_youtube_backup_videos(None, Some(&lists), None)
            .unwrap();
        assert_eq!(videos.len(), 1);
        assert_eq!(videos[0]["raw"]["id"], Value::from("v2"));
    }

    #[test]
    fn select_youtube_backup_videos_truncates_to_limit() {
        let mut storage = open_test_storage();
        for i in 0..5 {
            seed_video_item(
                &mut storage,
                "yt",
                "youtube",
                &format!("yt:v{i}"),
                &format!("v{i}"),
                None,
            );
        }
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let videos = service
            .select_youtube_backup_videos(None, None, Some(2))
            .unwrap();
        assert_eq!(videos.len(), 2);
    }

    #[test]
    fn select_youtube_backup_videos_restricts_to_the_given_source_names() {
        let mut storage = open_test_storage();
        seed_video_item(&mut storage, "a", "youtube", "a:v1", "v1", None);
        seed_video_item(&mut storage, "b", "youtube", "b:v2", "v2", None);
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let sources = vec!["b".to_string()];
        let videos = service
            .select_youtube_backup_videos(Some(&sources), None, None)
            .unwrap();
        assert_eq!(videos.len(), 1);
        assert_eq!(videos[0]["raw"]["id"], Value::from("v2"));
    }

    #[test]
    fn select_youtube_backup_videos_with_no_matches_returns_empty() {
        let mut storage = open_test_storage();
        seed_video_item(&mut storage, "rd", "raindrop", "rd:v1", "v1", None);
        let config = test_config(HashMap::new());
        let registry = ConnectorRegistry::from_resolved([]);
        let runner = ScriptedRunner::success(BatchResult::default(), 0);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);

        let videos = service
            .select_youtube_backup_videos(None, None, None)
            .unwrap();
        assert!(videos.is_empty());
    }
}
