//! Concrete `Storage` implementation over SQLite.
//!
//! Mirrors `SqliteStorage` in `src/dbs/storage/sqlite.py` in
//! baileyrd/Daily-Backup-System (pinned `@6cc6491`). Issue #36 is large
//! (~1100 lines in the reference) and its own acceptance checklist calls
//! for splitting the work across multiple PRs by trait section. Landed:
//! schema lifecycle, sources, runs, cursor/state, locking (first PR);
//! items/batch commit including media archiving (second PR); and
//! **export/browse/stats/maintenance** (this PR, closing #36).
//!
//! Differences from the reference, all deliberate:
//! * The reference's `transaction()` context manager isn't ported (see
//!   #11's note on why `Storage` has no such combinator) — each method
//!   here opens its own `rusqlite` transaction directly.
//! * `open_connection` (#12) already runs migrations, so `migrate()` here
//!   is a redundant-but-idempotent second call, matching the trait's
//!   "idempotent" contract rather than the reference's constructor/
//!   `migrate()` split.
//! * `close()` cannot truly close-and-invalidate a Rust value in place;
//!   it best-effort runs `PRAGMA optimize` (mirroring the reference) and
//!   otherwise relies on `Drop` to close the connection.
//! * The reference's `finish_run` accepts `items_failed`; the `Storage`
//!   trait's `finish_run` does not expose that parameter (see #11), so
//!   the column keeps whatever `upsert_items`/schema default left it at.
//! * `PreparedItem::media` holds each `MediaRef` (#4/#17) round-tripped
//!   through `serde_json::Value` — `upsert_items` deserializes each entry
//!   back into a typed `MediaRef` rather than pulling fields out of the
//!   `Value` by hand.
//! * The reference's media resolution only ever reads **local files** off
//!   `url` (a URL is left as a bare reference in v1); connector-prefetched
//!   bytes travel via `MediaRef::data` instead of a dict `"data"` key —
//!   same behavior, typed field.
//! * `iter_items`/`iter_revisions`/`iter_media_blobs` collect their whole
//!   result set into a `Vec` before returning it as an iterator, rather
//!   than the reference's lazy `sqlite3` cursor generator. A `Box<dyn
//!   Iterator + 'a>` borrowing a live `rusqlite::Statement`/`Rows` across
//!   the call is a self-referential-lifetime problem this port doesn't
//!   take on; export result sets are bounded by what a single backup run
//!   holds anyway. Revisit if a real streaming need surfaces.
//! * `ItemRow` (`HashMap<String, Value>`) has no binary variant, so
//!   `get_media_blob`/`iter_media_blobs` encode blob bytes as a JSON
//!   array of byte values (`serde_json`'s default `Vec<u8>` encoding)
//!   rather than the reference's raw Python `bytes` — no `base64`
//!   dependency added for a row type already documented as "kept loose
//!   on purpose" (#11).

use std::collections::{HashMap, HashSet};
use std::path::Path;

use chrono::{DateTime, Utc};
use rusqlite::types::Value as SqlValue;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::errors::DbsError;
use crate::models::{Cursor, MediaRef};
use crate::storage::sqlite::open_connection;
use crate::storage::{BatchResult, ExportQuery, ItemRow, PreparedItem, SourceRecord, Storage};
use crate::timeutil::{iso_z, parse_iso};

mod filter;
mod rows;
#[cfg(test)]
mod tests;
mod write;

use filter::*;
use rows::*;
use write::*;

/// SQLite's default variable limit is comfortably above this; matches the
/// reference's own chunk size for `IN (...)` clauses built from a
/// caller-controlled list.
const CHUNK_SIZE: usize = 400;

/// The subset of an existing `items` row `upsert_items` needs to decide
/// how to classify an incoming [`PreparedItem`] against it.
#[derive(Debug, Clone)]
struct ExistingRow {
    id: i64,
    content_hash: String,
    revision: i64,
    deleted: bool,
}

fn is_memory_path(path: &str) -> bool {
    path.is_empty() || path == ":memory:" || path.starts_with("file::memory:")
}

fn storage_err(context: &str, e: rusqlite::Error) -> DbsError {
    DbsError::Storage(format!("{context}: {e}"))
}

/// A SQLite-backed [`Storage`]. See the module doc-comment for what this
/// PR does and doesn't implement yet.
pub struct SqliteStorage {
    path: String,
    conn: Connection,
    /// Set by [`Self::ensure_fts`] — `false` degrades `browse_items`'s
    /// text search to the `LIKE`-only path (see #47).
    fts_enabled: bool,
}

impl SqliteStorage {
    /// Opens (creating/migrating as needed) a database at `path`, or a
    /// private in-memory database for `":memory:"`/`""`/`file::memory:`.
    pub fn open(path: &str) -> Result<Self, DbsError> {
        let conn = open_connection(path)?;
        let mut storage = Self {
            path: path.to_string(),
            conn,
            fts_enabled: false,
        };
        storage.fts_enabled = storage.ensure_fts()?;
        Ok(storage)
    }

    fn now(&self) -> String {
        iso_z(Utc::now())
    }

    /// Creates/refreshes the FTS5 index over `items(title, body)`.
    ///
    /// Deliberately **not** a numbered migration (see
    /// `storage::migrations`): a build of SQLite without the FTS5 module
    /// would fail a migration permanently, whereas this ensure-step just
    /// returns `false` and `browse_items` falls back to `LIKE` — matches
    /// the reference's `_ensure_fts`. External-content table + triggers
    /// keep the index in sync with every write path; the backfill runs
    /// once (index empty, `items` not).
    fn ensure_fts(&mut self) -> Result<bool, DbsError> {
        let existed: bool = self
            .conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='items_fts'",
                [],
                |_| Ok(true),
            )
            .optional()
            .map_err(|e| storage_err("failed to check for an existing FTS5 index", e))?
            .unwrap_or(false);

        if self
            .conn
            .execute(
                "CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(\
                     title, body, content='items', content_rowid='id')",
                [],
            )
            .is_err()
        {
            // SQLite built without the FTS5 module — degrade safely.
            return Ok(false);
        }

        self.conn
            .execute_batch(
                "CREATE TRIGGER IF NOT EXISTS items_fts_ai AFTER INSERT ON items BEGIN \
                     INSERT INTO items_fts(rowid, title, body) VALUES (new.id, new.title, new.body); \
                 END;
                 CREATE TRIGGER IF NOT EXISTS items_fts_ad AFTER DELETE ON items BEGIN \
                     INSERT INTO items_fts(items_fts, rowid, title, body) \
                     VALUES ('delete', old.id, old.title, old.body); \
                 END;
                 CREATE TRIGGER IF NOT EXISTS items_fts_au AFTER UPDATE OF title, body ON items BEGIN \
                     INSERT INTO items_fts(items_fts, rowid, title, body) \
                     VALUES ('delete', old.id, old.title, old.body); \
                     INSERT INTO items_fts(rowid, title, body) VALUES (new.id, new.title, new.body); \
                 END;",
            )
            .map_err(|e| storage_err("failed to create FTS5 sync triggers", e))?;

        if !existed {
            // First enable on a pre-FTS database: build the index from
            // the existing rows. ('rebuild' is FTS5's own backfill for
            // external-content tables — a bare COUNT can't detect
            // emptiness here, since reads pass through to the content
            // table.)
            let tx = self
                .conn
                .transaction()
                .map_err(|e| storage_err("failed to begin FTS5 backfill transaction", e))?;
            tx.execute("INSERT INTO items_fts(items_fts) VALUES('rebuild')", [])
                .map_err(|e| storage_err("failed to backfill the FTS5 index", e))?;
            tx.commit()
                .map_err(|e| storage_err("failed to commit the FTS5 backfill", e))?;
        }
        Ok(true)
    }
}

impl Storage for SqliteStorage {
    fn migrate(&mut self) -> Result<(), DbsError> {
        crate::storage::migrations::migrate(&mut self.conn)?;
        self.fts_enabled = self.ensure_fts()?;
        Ok(())
    }

    fn close(&mut self) {
        let _ = self.conn.execute("PRAGMA optimize", []);
    }

    fn spawn(&self) -> Option<Box<dyn Storage>> {
        if is_memory_path(&self.path) {
            return None;
        }
        Self::open(&self.path)
            .ok()
            .map(|s| Box::new(s) as Box<dyn Storage>)
    }

    // -- sources ------------------------------------------------------------

    fn upsert_source(
        &mut self,
        name: &str,
        type_: &str,
        plugin_id: &str,
        config_json: &str,
        schema_version: u32,
    ) -> Result<SourceRecord, DbsError> {
        let now = self.now();
        self.conn
            .execute(
                "INSERT INTO sources(name, type, plugin_id, config_json, schema_version, enabled, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
                 ON CONFLICT(name) DO UPDATE SET
                     type=excluded.type,
                     plugin_id=excluded.plugin_id,
                     config_json=excluded.config_json,
                     schema_version=excluded.schema_version",
                params![name, type_, plugin_id, config_json, schema_version, now],
            )
            .map_err(|e| storage_err("failed to upsert source", e))?;
        self.get_source(name)?
            .ok_or_else(|| DbsError::Storage(format!("source {name:?} vanished after upsert")))
    }

    fn get_source(&self, name: &str) -> Result<Option<SourceRecord>, DbsError> {
        self.conn
            .query_row(
                "SELECT * FROM sources WHERE name=?1",
                params![name],
                row_to_source,
            )
            .optional()
            .map_err(|e| storage_err("failed to read source", e))
    }

    fn list_sources(&self) -> Result<Vec<SourceRecord>, DbsError> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM sources ORDER BY name")
            .map_err(|e| storage_err("failed to prepare list_sources", e))?;
        let rows = stmt
            .query_map([], row_to_source)
            .map_err(|e| storage_err("failed to list sources", e))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read source row", e))
    }

    fn delete_source(&mut self, name: &str) -> Result<bool, DbsError> {
        let affected = self
            .conn
            .execute("DELETE FROM sources WHERE name=?1", params![name])
            .map_err(|e| storage_err("failed to delete source", e))?;
        Ok(affected > 0)
    }

    // -- runs -----------------------------------------------------------------

    fn begin_run(
        &mut self,
        source_id: i64,
        plugin_id: &str,
        mode: &str,
        cursor_before: Option<&str>,
    ) -> Result<i64, DbsError> {
        let now = self.now();
        self.conn
            .execute(
                "INSERT INTO sync_runs(source_id, plugin_id, status, mode, started_at, cursor_before)
                 VALUES (?1, ?2, 'running', ?3, ?4, ?5)",
                params![source_id, plugin_id, mode, now, cursor_before],
            )
            .map_err(|e| storage_err("failed to begin run", e))?;
        Ok(self.conn.last_insert_rowid())
    }

    fn finish_run(
        &mut self,
        run_id: i64,
        status: &str,
        stats: &BatchResult,
        items_seen: u64,
        cursor_after: Option<&str>,
        error: Option<&str>,
        warnings: &[String],
    ) -> Result<(), DbsError> {
        let now = self.now();
        let duration_ms = self.run_duration_ms(run_id, &now)?;
        let warnings_json = if warnings.is_empty() {
            None
        } else {
            Some(
                serde_json::to_string(warnings)
                    .map_err(|e| DbsError::Storage(format!("failed to encode warnings: {e}")))?,
            )
        };
        self.conn
            .execute(
                "UPDATE sync_runs SET
                     status=?1, finished_at=?2, items_seen=?3, items_created=?4,
                     items_updated=?5, items_unchanged=?6, items_deleted=?7,
                     items_undeleted=?8, revisions=?9, cursor_after=?10, error=?11,
                     warnings=?12, duration_ms=?13
                 WHERE id=?14",
                params![
                    status,
                    now,
                    sql_i64(items_seen),
                    sql_i64(stats.created),
                    sql_i64(stats.updated),
                    sql_i64(stats.unchanged),
                    sql_i64(stats.deleted),
                    sql_i64(stats.undeleted),
                    sql_i64(stats.revisions),
                    cursor_after,
                    error,
                    warnings_json,
                    duration_ms,
                    run_id,
                ],
            )
            .map_err(|e| storage_err("failed to finish run", e))?;
        Ok(())
    }

    fn reap_interrupted_runs(&mut self) -> Result<Vec<i64>, DbsError> {
        let now = self.now();
        let tx = self
            .conn
            .transaction()
            .map_err(|e| storage_err("failed to begin reap transaction", e))?;
        let ids: Vec<i64> = {
            let mut stmt = tx
                .prepare("SELECT id FROM sync_runs WHERE status='running'")
                .map_err(|e| storage_err("failed to prepare reap select", e))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, i64>(0))
                .map_err(|e| storage_err("failed to list running runs", e))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| storage_err("failed to read running run id", e))?
        };
        if !ids.is_empty() {
            tx.execute(
                "UPDATE sync_runs SET status='interrupted', finished_at=?1 WHERE status='running'",
                params![now],
            )
            .map_err(|e| storage_err("failed to mark runs interrupted", e))?;
        }
        tx.execute(
            "DELETE FROM source_locks WHERE run_id NOT IN
             (SELECT id FROM sync_runs WHERE status='running')",
            [],
        )
        .map_err(|e| storage_err("failed to clear stale locks", e))?;
        tx.commit()
            .map_err(|e| storage_err("failed to commit reap transaction", e))?;
        Ok(ids)
    }

    fn recent_runs(&self, source_id: Option<i64>, limit: u32) -> Result<Vec<ItemRow>, DbsError> {
        let sql = if source_id.is_some() {
            "SELECT r.*, s.name AS source_name FROM sync_runs r \
             JOIN sources s ON s.id = r.source_id \
             WHERE r.source_id=?1 ORDER BY r.started_at DESC, r.id DESC LIMIT ?2"
        } else {
            "SELECT r.*, s.name AS source_name FROM sync_runs r \
             JOIN sources s ON s.id = r.source_id \
             ORDER BY r.started_at DESC, r.id DESC LIMIT ?1"
        };
        let mut stmt = self
            .conn
            .prepare(sql)
            .map_err(|e| storage_err("failed to prepare recent_runs", e))?;
        let rows_iter = if let Some(sid) = source_id {
            stmt.query_map(params![sid, limit], row_to_run)
        } else {
            stmt.query_map(params![limit], row_to_run)
        }
        .map_err(|e| storage_err("failed to list recent runs", e))?;
        rows_iter
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read run row", e))
    }

    // -- items / batch commit -------------------------------------------------

    fn upsert_items(
        &mut self,
        source_id: i64,
        run_id: i64,
        items: &[PreparedItem],
        store_media: bool,
        max_media_bytes: u64,
    ) -> Result<BatchResult, DbsError> {
        self.upsert_in_tx(source_id, run_id, items, store_media, max_media_bytes, None)
    }

    /// Upserts the batch and saves the cursor in ONE transaction: a crash
    /// can never leave the cursor ahead of (or behind) its batch.
    fn commit_batch(
        &mut self,
        source_id: i64,
        run_id: i64,
        items: &[PreparedItem],
        cursor: Option<&Cursor>,
        store_media: bool,
        max_media_bytes: u64,
    ) -> Result<BatchResult, DbsError> {
        self.upsert_in_tx(
            source_id,
            run_id,
            items,
            store_media,
            max_media_bytes,
            Some(cursor),
        )
    }

    fn soft_delete_missing(
        &mut self,
        source_id: i64,
        live_ids: &HashSet<String>,
        run_id: i64,
        tag: Option<&str>,
    ) -> Result<u64, DbsError> {
        let now = self.now();
        let mut count: u64 = 0;
        let tx = self
            .conn
            .transaction()
            .map_err(|e| storage_err("failed to begin soft_delete_missing transaction", e))?;

        tx.execute(
            "CREATE TEMP TABLE IF NOT EXISTS _sweep_live(external_id TEXT PRIMARY KEY) WITHOUT ROWID",
            [],
        )
        .map_err(|e| storage_err("failed to create sweep temp table", e))?;
        tx.execute("DELETE FROM _sweep_live", [])
            .map_err(|e| storage_err("failed to clear sweep temp table", e))?;
        let live_ids_vec: Vec<&str> = live_ids.iter().map(String::as_str).collect();
        for chunk in live_ids_vec.chunks(CHUNK_SIZE) {
            let placeholders = vec!["(?)"; chunk.len()].join(",");
            let sql =
                format!("INSERT OR IGNORE INTO _sweep_live(external_id) VALUES {placeholders}");
            let params: Vec<&dyn rusqlite::ToSql> =
                chunk.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
            tx.execute(&sql, params.as_slice())
                .map_err(|e| storage_err("failed to populate sweep temp table", e))?;
        }

        let mut victims_sql = "SELECT id, revision, content_hash, raw_json, title \
             FROM items WHERE source_id=?1 AND deleted=0 \
             AND external_id NOT IN (SELECT external_id FROM _sweep_live)"
            .to_string();
        if tag.is_some() {
            victims_sql.push_str(TAG_FILTER);
        }
        struct Victim {
            id: i64,
            revision: i64,
            content_hash: String,
            raw_json: String,
            title: Option<String>,
        }
        let victims: Vec<Victim> = {
            let mut stmt = tx
                .prepare(&victims_sql)
                .map_err(|e| storage_err("failed to prepare sweep victim query", e))?;
            let row_fn = |row: &rusqlite::Row<'_>| {
                Ok(Victim {
                    id: row.get(0)?,
                    revision: row.get(1)?,
                    content_hash: row.get(2)?,
                    raw_json: row.get(3)?,
                    title: row.get(4)?,
                })
            };
            let rows = if let Some(t) = tag {
                stmt.query_map(params![source_id, t], row_fn)
            } else {
                stmt.query_map(params![source_id], row_fn)
            }
            .map_err(|e| storage_err("failed to list sweep victims", e))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| storage_err("failed to read sweep victim row", e))?
        };

        for v in &victims {
            let new_rev = v.revision + 1;
            tx.execute(
                "UPDATE items SET deleted=1, deleted_at=?1, revision=?2, \
                 last_changed_at=?1, observed_run_id=?3 WHERE id=?4",
                params![now, new_rev, run_id, v.id],
            )
            .map_err(|e| storage_err("failed to soft-delete item", e))?;
            tx.execute(
                "INSERT INTO item_revisions(
                     item_id, revision, content_hash, raw_json, title,
                     captured_at, captured_run_id, change_kind)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,'deleted')",
                params![
                    v.id,
                    new_rev,
                    v.content_hash,
                    v.raw_json,
                    v.title,
                    now,
                    run_id
                ],
            )
            .map_err(|e| storage_err("failed to write sweep deletion revision", e))?;
            count += 1;
        }
        tx.execute("DELETE FROM _sweep_live", [])
            .map_err(|e| storage_err("failed to clear sweep temp table", e))?;
        tx.commit()
            .map_err(|e| storage_err("failed to commit soft_delete_missing transaction", e))?;
        Ok(count)
    }

    fn live_external_ids(
        &self,
        source_id: i64,
        tag: Option<&str>,
    ) -> Result<HashSet<String>, DbsError> {
        let mut sql = "SELECT external_id FROM items WHERE source_id=?1 AND deleted=0".to_string();
        if tag.is_some() {
            sql.push_str(TAG_FILTER);
        }
        let mut stmt = self
            .conn
            .prepare(&sql)
            .map_err(|e| storage_err("failed to prepare live_external_ids", e))?;
        let row_fn = |row: &rusqlite::Row<'_>| row.get::<_, String>(0);
        let rows = if let Some(t) = tag {
            stmt.query_map(params![source_id, t], row_fn)
        } else {
            stmt.query_map(params![source_id], row_fn)
        }
        .map_err(|e| storage_err("failed to list live external ids", e))?;
        rows.collect::<Result<HashSet<_>, _>>()
            .map_err(|e| storage_err("failed to read live external id row", e))
    }

    // -- cursor / state ---------------------------------------------------------

    fn save_cursor(
        &mut self,
        source_id: i64,
        cursor: Option<&Cursor>,
        watermark: Option<&str>,
        run_id: i64,
    ) -> Result<(), DbsError> {
        save_cursor_on(
            &self.conn,
            &self.now(),
            source_id,
            cursor,
            watermark,
            run_id,
        )
    }

    fn load_cursor(
        &self,
        source_id: i64,
    ) -> Result<(Option<Cursor>, Option<DateTime<Utc>>), DbsError> {
        let row: Option<(Option<String>, Option<String>)> = self
            .conn
            .query_row(
                "SELECT cursor_json, watermark FROM sync_state WHERE source_id=?1",
                params![source_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|e| storage_err("failed to load cursor", e))?;
        let Some((cursor_json, watermark)) = row else {
            return Ok((None, None));
        };
        let cursor = cursor_json
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()
            .map_err(|e| DbsError::Storage(format!("failed to decode cursor: {e}")))?
            .map(|value| Cursor { value });
        Ok((cursor, parse_iso(watermark.as_deref())))
    }

    fn get_run_count(&self, source_id: i64) -> Result<u64, DbsError> {
        let count: Option<i64> = self
            .conn
            .query_row(
                "SELECT run_count FROM sync_state WHERE source_id=?1",
                params![source_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| storage_err("failed to read run_count", e))?;
        Ok(count.unwrap_or(0) as u64)
    }

    fn increment_run_count(&mut self, source_id: i64) -> Result<(), DbsError> {
        let now = self.now();
        self.conn
            .execute(
                "INSERT INTO sync_state(source_id, run_count, updated_at)
                 VALUES (?1, 1, ?2)
                 ON CONFLICT(source_id) DO UPDATE SET run_count = sync_state.run_count + 1",
                params![source_id, now],
            )
            .map_err(|e| storage_err("failed to increment run_count", e))?;
        Ok(())
    }

    // -- locking ----------------------------------------------------------------

    fn acquire_lock(&mut self, source_id: i64, run_id: i64) -> Result<bool, DbsError> {
        let now = self.now();
        match self.conn.execute(
            "INSERT INTO source_locks(source_id, run_id, acquired_at) VALUES (?1, ?2, ?3)",
            params![source_id, run_id, now],
        ) {
            Ok(_) => Ok(true),
            Err(rusqlite::Error::SqliteFailure(e, _))
                if e.code == rusqlite::ErrorCode::ConstraintViolation =>
            {
                Ok(false)
            }
            Err(e) => Err(storage_err("failed to acquire lock", e)),
        }
    }

    fn release_lock(&mut self, source_id: i64) -> Result<(), DbsError> {
        self.conn
            .execute(
                "DELETE FROM source_locks WHERE source_id=?1",
                params![source_id],
            )
            .map_err(|e| storage_err("failed to release lock", e))?;
        Ok(())
    }

    // -- export / stats -----------------------------------------------------------

    fn iter_items<'a>(
        &'a self,
        query: &ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        let (where_clause, params) = build_filter(query);
        let sql = format!(
            "SELECT i.*, s.name AS source_name, s.type AS source_type \
             FROM items i JOIN sources s ON s.id = i.source_id \
             WHERE {where_clause} ORDER BY s.name, i.item_created_at, i.external_id"
        );
        let mut stmt = self
            .conn
            .prepare(&sql)
            .map_err(|e| storage_err("failed to prepare iter_items", e))?;
        let rows = stmt
            .query_map(
                rusqlite::params_from_iter(params),
                row_to_item(query.include_raw),
            )
            .map_err(|e| storage_err("failed to run iter_items", e))?;
        let items: Vec<ItemRow> = rows
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read iter_items row", e))?;
        Ok(Box::new(items.into_iter()))
    }

    fn iter_revisions<'a>(
        &'a self,
        query: &ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        let (where_clause, params) = build_filter(query);
        let sql = format!(
            "SELECT s.name AS source_name, s.type AS source_type, i.external_id, \
             i.item_kind, rv.revision, rv.content_hash, rv.change_kind, \
             rv.captured_at, rv.title, rv.raw_json \
             FROM item_revisions rv \
             JOIN items i ON i.id = rv.item_id \
             JOIN sources s ON s.id = i.source_id \
             WHERE {where_clause} ORDER BY s.name, i.external_id, rv.revision"
        );
        let mut stmt = self
            .conn
            .prepare(&sql)
            .map_err(|e| storage_err("failed to prepare iter_revisions", e))?;
        let rows = stmt
            .query_map(
                rusqlite::params_from_iter(params),
                row_to_revision(query.include_raw),
            )
            .map_err(|e| storage_err("failed to run iter_revisions", e))?;
        let items: Vec<ItemRow> = rows
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read iter_revisions row", e))?;
        Ok(Box::new(items.into_iter()))
    }

    fn iter_media_blobs<'a>(
        &'a self,
        query: &ExportQuery,
    ) -> Result<Box<dyn Iterator<Item = ItemRow> + 'a>, DbsError> {
        let (where_clause, params) = build_filter(query);
        let sql = format!(
            "SELECT s.name AS source_name, i.external_id, m.filename, m.kind, \
             m.mime, m.sha256, m.byte_size, m.data \
             FROM media m JOIN items i ON i.id = m.item_id JOIN sources s ON s.id = i.source_id \
             WHERE {where_clause} AND m.data IS NOT NULL ORDER BY s.name, i.external_id"
        );
        let mut stmt = self
            .conn
            .prepare(&sql)
            .map_err(|e| storage_err("failed to prepare iter_media_blobs", e))?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params), row_to_media_blob)
            .map_err(|e| storage_err("failed to run iter_media_blobs", e))?;
        let items: Vec<ItemRow> = rows
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read iter_media_blobs row", e))?;
        Ok(Box::new(items.into_iter()))
    }

    fn item_counts(&self, source_id: i64) -> Result<(u64, u64, u64), DbsError> {
        let (total, deleted): (i64, i64) = self
            .conn
            .query_row(
                "SELECT COUNT(*) AS total, \
                 SUM(CASE WHEN deleted=1 THEN 1 ELSE 0 END) AS deleted \
                 FROM items WHERE source_id=?1",
                params![source_id],
                |row| Ok((row.get(0)?, row.get::<_, Option<i64>>(1)?.unwrap_or(0))),
            )
            .map_err(|e| storage_err("failed to count items", e))?;
        let total = total.max(0) as u64;
        let deleted = deleted.max(0) as u64;
        Ok((total, total.saturating_sub(deleted), deleted))
    }

    fn browse_items(
        &self,
        query: &ExportQuery,
        text: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<ItemRow>, u64), DbsError> {
        // Text search: FTS5 when available (all-words, case-insensitive,
        // final-token prefix so search-as-you-type works), falling back
        // to the original LIKE substring scan — both when SQLite lacks
        // the FTS5 module and when a pathological query string trips
        // MATCH's parser. Mirrors the reference's `attempts` list.
        let (base_where, base_params) = build_filter(query);
        let mut attempts: Vec<(String, Vec<SqlValue>)> = Vec::new();
        if let Some(t) = text {
            if self.fts_enabled {
                let mut p = base_params.clone();
                p.push(SqlValue::Text(fts_match_query(t)));
                attempts.push((
                    format!(
                        "{base_where} AND i.id IN \
                         (SELECT rowid FROM items_fts WHERE items_fts MATCH ?)"
                    ),
                    p,
                ));
            }
        }
        if let Some(t) = text {
            let like = like_pattern(t);
            let mut p = base_params.clone();
            p.push(SqlValue::Text(like.clone()));
            p.push(SqlValue::Text(like));
            attempts.push((
                format!(
                    "{base_where} AND (i.title LIKE ? ESCAPE '\\' OR i.body LIKE ? ESCAPE '\\')"
                ),
                p,
            ));
        } else {
            attempts.push((base_where, base_params));
        }

        let mut last_err = None;
        for (where_clause, params) in attempts {
            match self.try_browse_items(&where_clause, params, limit, offset) {
                Ok(result) => return Ok(result),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            DbsError::Storage("browse_items produced no query attempts".to_string())
        }))
    }

    fn tag_counts(
        &self,
        source: &str,
        include_deleted: bool,
    ) -> Result<Vec<(String, u64)>, DbsError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT j.value, COUNT(*) FROM items i \
                 JOIN sources s ON s.id = i.source_id, json_each(i.tags_json) j \
                 WHERE s.name = ?1 AND (?2 OR i.deleted = 0) AND j.type = 'text' \
                 GROUP BY j.value ORDER BY COUNT(*) DESC, j.value",
            )
            .map_err(|e| storage_err("failed to prepare tag_counts", e))?;
        let rows = stmt
            .query_map(params![source, include_deleted], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
            })
            .map_err(|e| storage_err("failed to count tags", e))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read tag counts", e))
    }

    fn get_item(&self, item_id: i64) -> Result<Option<ItemRow>, DbsError> {
        let row: Option<ItemRow> = self
            .conn
            .query_row(
                "SELECT i.*, s.name AS source_name, s.type AS source_type \
                 FROM items i JOIN sources s ON s.id = i.source_id WHERE i.id=?1",
                params![item_id],
                row_to_item(true),
            )
            .optional()
            .map_err(|e| storage_err("failed to read item", e))?;
        let Some(mut out) = row else {
            return Ok(None);
        };
        out.insert("id".to_string(), Value::from(item_id));
        out.insert("media".to_string(), self.media_for_item(item_id)?);
        Ok(Some(out))
    }

    fn get_media_blob(&self, media_id: i64) -> Result<Option<ItemRow>, DbsError> {
        type MediaBlobRow = (i64, i64, Option<String>, Option<String>, Vec<u8>);
        let row: Option<MediaBlobRow> = self
            .conn
            .query_row(
                "SELECT id, item_id, filename, mime, data FROM media WHERE id=?1 AND data IS NOT NULL",
                params![media_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .optional()
            .map_err(|e| storage_err("failed to read media blob", e))?;
        let Some((id, item_id, filename, mime, data)) = row else {
            return Ok(None);
        };
        let mut out = ItemRow::new();
        out.insert("id".to_string(), Value::from(id));
        out.insert("item_id".to_string(), Value::from(item_id));
        out.insert("filename".to_string(), opt_string(filename));
        out.insert("mime".to_string(), opt_string(mime));
        out.insert(
            "data".to_string(),
            serde_json::to_value(&data).unwrap_or(Value::Null),
        );
        Ok(Some(out))
    }

    fn metrics(&self) -> Result<ItemRow, DbsError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT s.name AS source, i.item_kind AS kind, COUNT(*) AS total, \
                 SUM(CASE WHEN i.deleted=0 THEN 1 ELSE 0 END) AS live \
                 FROM items i JOIN sources s ON s.id = i.source_id \
                 GROUP BY s.name, i.item_kind ORDER BY s.name, i.item_kind",
            )
            .map_err(|e| storage_err("failed to prepare metrics", e))?;
        let by_source_kind: Vec<Value> = stmt
            .query_map([], |row| {
                let total: i64 = row.get("total")?;
                let live: i64 = row.get::<_, Option<i64>>("live")?.unwrap_or(0);
                Ok(serde_json::json!({
                    "source": row.get::<_, String>("source")?,
                    "kind": row.get::<_, String>("kind")?,
                    "total": total,
                    "live": live,
                    "deleted": total - live,
                }))
            })
            .map_err(|e| storage_err("failed to run metrics", e))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read metrics row", e))?;

        let revision_count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM item_revisions", [], |row| row.get(0))
            .map_err(|e| storage_err("failed to count revisions", e))?;
        let (media_count, media_bytes): (i64, i64) = self
            .conn
            .query_row(
                "SELECT COUNT(*) AS n, COALESCE(SUM(byte_size), 0) AS bytes \
                 FROM media WHERE data IS NOT NULL",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| storage_err("failed to count media", e))?;

        let mut out = ItemRow::new();
        out.insert("by_source_kind".to_string(), Value::Array(by_source_kind));
        out.insert("revision_count".to_string(), Value::from(revision_count));
        out.insert("media_count".to_string(), Value::from(media_count));
        out.insert("media_bytes".to_string(), Value::from(media_bytes));
        Ok(out)
    }

    fn integrity_check(&self) -> Result<String, DbsError> {
        self.conn
            .query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
            .map_err(|e| storage_err("failed to run integrity_check", e))
    }

    // -- maintenance ----------------------------------------------------------------

    fn maintain(&mut self, vacuum: bool) -> Result<ItemRow, DbsError> {
        let size_before = self.file_size();
        let wal_ok: i64 = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .map_err(|e| storage_err("failed to checkpoint WAL", e))?;
        self.conn
            .execute("PRAGMA optimize", [])
            .map_err(|e| storage_err("failed to optimize", e))?;
        if vacuum {
            self.conn
                .execute("VACUUM", [])
                .map_err(|e| storage_err("failed to vacuum", e))?;
        }
        let size_after = self.file_size();

        let mut out = ItemRow::new();
        out.insert("path".to_string(), Value::from(self.path.clone()));
        out.insert("wal_checkpointed".to_string(), Value::from(wal_ok == 0));
        out.insert("optimized".to_string(), Value::from(true));
        out.insert("vacuumed".to_string(), Value::from(vacuum));
        out.insert("size_before".to_string(), Value::from(size_before));
        out.insert("size_after".to_string(), Value::from(size_after));
        Ok(out)
    }

    fn prune_revisions(&mut self, source_id: i64, keep: u32) -> Result<u64, DbsError> {
        if keep == 0 {
            return Ok(0);
        }
        let affected = self
            .conn
            .execute(
                "DELETE FROM item_revisions WHERE id IN (
                     SELECT rv.id FROM item_revisions rv
                     JOIN items i ON i.id = rv.item_id
                     WHERE i.source_id = ?1
                       AND rv.id NOT IN (
                         SELECT rv2.id FROM item_revisions rv2
                         WHERE rv2.item_id = rv.item_id
                         ORDER BY rv2.revision DESC LIMIT ?2
                       )
                 )",
                params![source_id, keep],
            )
            .map_err(|e| storage_err("failed to prune revisions", e))?;
        Ok(affected as u64)
    }

    fn vacuum_into(&self, dest: &Path) -> Result<u64, DbsError> {
        if dest.exists() {
            return Err(DbsError::Storage(format!(
                "snapshot target already exists: {}",
                dest.display()
            )));
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                DbsError::Storage(format!("failed to create snapshot parent directory: {e}"))
            })?;
        }
        let dest_str = dest.to_str().ok_or_else(|| {
            DbsError::Storage("snapshot destination path is not valid UTF-8".to_string())
        })?;
        self.conn
            .execute("VACUUM INTO ?1", params![dest_str])
            .map_err(|e| storage_err("failed to vacuum into snapshot", e))?;
        std::fs::metadata(dest)
            .map(|m| m.len())
            .map_err(|e| DbsError::Storage(format!("failed to stat snapshot: {e}")))
    }
}

impl SqliteStorage {
    /// Shared body of `upsert_items`/`commit_batch`. `cursor` is `None` to
    /// leave the cursor alone, or `Some(c)` to save `c` (itself possibly
    /// `None`, which clears it) in the same transaction.
    fn upsert_in_tx(
        &mut self,
        source_id: i64,
        run_id: i64,
        items: &[PreparedItem],
        store_media: bool,
        max_media_bytes: u64,
        cursor: Option<Option<&Cursor>>,
    ) -> Result<BatchResult, DbsError> {
        let mut res = BatchResult::default();
        if items.is_empty() {
            // Nothing to batch: still advance the cursor.
            if let Some(c) = cursor {
                save_cursor_on(&self.conn, &self.now(), source_id, c, None, run_id)?;
            }
            return Ok(res);
        }
        let now = self.now();
        let external_ids: Vec<&str> = items.iter().map(|it| it.external_id.as_str()).collect();
        let mut existing = self.existing_index(source_id, &external_ids)?;

        let tx = self
            .conn
            .transaction()
            .map_err(|e| storage_err("failed to begin upsert_items transaction", e))?;
        for it in items {
            track_watermark(&mut res, it.item_updated_at.as_deref());
            match existing.remove(&it.external_id) {
                None => {
                    let inserted = insert_item(
                        &tx,
                        source_id,
                        run_id,
                        it,
                        &now,
                        &mut res,
                        store_media,
                        max_media_bytes,
                    )?;
                    existing.insert(it.external_id.clone(), inserted);
                }
                Some(ex) => {
                    let updated = update_item(
                        &tx,
                        run_id,
                        &ex,
                        it,
                        &now,
                        &mut res,
                        store_media,
                        max_media_bytes,
                    )?;
                    existing.insert(it.external_id.clone(), updated);
                }
            }
        }
        if let Some(c) = cursor {
            save_cursor_on(
                &tx,
                &now,
                source_id,
                c,
                res.max_updated_at.as_deref(),
                run_id,
            )?;
        }
        tx.commit()
            .map_err(|e| storage_err("failed to commit upsert_items transaction", e))?;
        Ok(res)
    }

    /// Milliseconds from the run's `started_at` to `finished_at`, or
    /// `None` if the start is missing/unparseable — mirrors the
    /// reference's `_run_duration_ms` (derived from stored timestamps so
    /// it always agrees with them, rather than an independently-tracked
    /// wall-clock duration).
    fn run_duration_ms(&self, run_id: i64, finished_at: &str) -> Result<Option<i64>, DbsError> {
        let started_at: Option<String> = self
            .conn
            .query_row(
                "SELECT started_at FROM sync_runs WHERE id=?1",
                params![run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| storage_err("failed to read run started_at", e))?;
        let (Some(started), Some(finished)) = (
            parse_iso(started_at.as_deref()),
            parse_iso(Some(finished_at)),
        ) else {
            return Ok(None);
        };
        Ok(Some((finished - started).num_milliseconds().max(0)))
    }

    /// Looks up existing `items` rows for a batch of external ids, chunked
    /// to stay under SQLite's bound-variable limit — mirrors the
    /// reference's `_existing_index`.
    fn existing_index(
        &self,
        source_id: i64,
        external_ids: &[&str],
    ) -> Result<HashMap<String, ExistingRow>, DbsError> {
        let mut index = HashMap::new();
        for chunk in external_ids.chunks(CHUNK_SIZE) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT id, external_id, content_hash, revision, deleted \
                 FROM items WHERE source_id=? AND external_id IN ({placeholders})"
            );
            let mut stmt = self
                .conn
                .prepare(&sql)
                .map_err(|e| storage_err("failed to prepare existing_index query", e))?;
            let mut bound: Vec<&dyn rusqlite::ToSql> = Vec::with_capacity(chunk.len() + 1);
            bound.push(&source_id);
            for id in chunk {
                bound.push(id);
            }
            let rows = stmt
                .query_map(bound.as_slice(), |row| {
                    let external_id: String = row.get(1)?;
                    Ok((
                        external_id,
                        ExistingRow {
                            id: row.get(0)?,
                            content_hash: row.get(2)?,
                            revision: row.get(3)?,
                            deleted: row.get::<_, i64>(4)? != 0,
                        },
                    ))
                })
                .map_err(|e| storage_err("failed to query existing items", e))?;
            for row in rows {
                let (external_id, existing) =
                    row.map_err(|e| storage_err("failed to read existing item row", e))?;
                index.insert(external_id, existing);
            }
        }
        Ok(index)
    }

    /// All media rows for one item (metadata only — `has_data` reports
    /// whether bytes were archived, without loading them). Mirrors the
    /// reference's `_media_for_item`.
    fn media_for_item(&self, item_id: i64) -> Result<Value, DbsError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT id, url, kind, filename, mime, sha256, byte_size, local_path, \
                 (data IS NOT NULL) AS has_data \
                 FROM media WHERE item_id=?1 ORDER BY id",
            )
            .map_err(|e| storage_err("failed to prepare media_for_item", e))?;
        let rows = stmt
            .query_map(params![item_id], |row| {
                Ok(serde_json::json!({
                    "id": row.get::<_, i64>("id")?,
                    "url": row.get::<_, String>("url")?,
                    "kind": row.get::<_, String>("kind")?,
                    "filename": row.get::<_, Option<String>>("filename")?,
                    "mime": row.get::<_, Option<String>>("mime")?,
                    "sha256": row.get::<_, Option<String>>("sha256")?,
                    "byte_size": row.get::<_, Option<i64>>("byte_size")?,
                    "local_path": row.get::<_, Option<String>>("local_path")?,
                    "has_data": row.get::<_, i64>("has_data")? != 0,
                }))
            })
            .map_err(|e| storage_err("failed to query media_for_item", e))?;
        let items: Vec<Value> = rows
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read media_for_item row", e))?;
        Ok(Value::Array(items))
    }

    /// The database file's size in bytes, or `0` for an in-memory database
    /// or one that no longer exists on disk — mirrors the reference's
    /// `_file_size` (which also swallows the `:memory:` case as an error
    /// it treats as "no size").
    fn file_size(&self) -> i64 {
        std::fs::metadata(&self.path)
            .map(|m| m.len() as i64)
            .unwrap_or(0)
    }

    /// Runs one `browse_items` "attempt" (a fully-built `where_clause` +
    /// `params`, from either the FTS5 or `LIKE` search path, or no text
    /// search at all) — count then page. A single unit so
    /// `browse_items` can try the next attempt on any error.
    fn try_browse_items(
        &self,
        where_clause: &str,
        params: Vec<SqlValue>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<ItemRow>, u64), DbsError> {
        let total: i64 = self
            .conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM items i JOIN sources s ON s.id = i.source_id WHERE {where_clause}"
                ),
                rusqlite::params_from_iter(params.clone()),
                |row| row.get(0),
            )
            .map_err(|e| storage_err("failed to count browse_items", e))?;

        let sql = format!(
            "SELECT i.*, s.name AS source_name, s.type AS source_type, \
             (SELECT COUNT(*) FROM media m WHERE m.item_id = i.id AND m.data IS NOT NULL) AS media_count, \
             COALESCE(\
                 (SELECT m.url FROM media m WHERE m.item_id = i.id AND m.kind = 'image' \
                  ORDER BY m.id LIMIT 1), \
                 CASE WHEN json_extract(i.raw_json, '$.videoLink') LIKE '%youtu%' \
                       OR json_extract(i.raw_json, '$.videoLink') LIKE '%loom.com%' \
                       OR json_extract(i.raw_json, '$.videoLink') LIKE '%vimeo.com%' \
                      THEN json_extract(i.raw_json, '$.videoLink') END\
             ) AS thumb_url \
             FROM items i JOIN sources s ON s.id = i.source_id \
             WHERE {where_clause} ORDER BY i.item_created_at DESC, i.id DESC LIMIT ? OFFSET ?"
        );
        let mut stmt = self
            .conn
            .prepare(&sql)
            .map_err(|e| storage_err("failed to prepare browse_items", e))?;
        let mut all_params = params;
        all_params.push(SqlValue::Integer(limit.max(1) as i64));
        all_params.push(SqlValue::Integer(offset as i64));
        let rows = stmt
            .query_map(rusqlite::params_from_iter(all_params), row_to_browse_item)
            .map_err(|e| storage_err("failed to run browse_items", e))?;
        let items: Vec<ItemRow> = rows
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| storage_err("failed to read browse_items row", e))?;
        Ok((items, total.max(0) as u64))
    }
}
