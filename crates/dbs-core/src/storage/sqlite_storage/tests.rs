//! `SqliteStorage` tests.

use super::*;

fn open() -> SqliteStorage {
    SqliteStorage::open(":memory:").unwrap()
}

#[test]
fn migrate_is_idempotent_after_open() {
    let mut storage = open();
    storage.migrate().unwrap();
    storage.migrate().unwrap();
}

#[test]
fn upsert_source_creates_then_updates() {
    let mut storage = open();
    let created = storage
        .upsert_source("raindrop", "raindrop", "rusty_dbs:raindrop", "{}", 1)
        .unwrap();
    assert_eq!(created.name, "raindrop");
    assert!(created.enabled);

    let updated = storage
        .upsert_source("raindrop", "raindrop", "rusty_dbs:raindrop", "{\"x\":1}", 2)
        .unwrap();
    assert_eq!(updated.id, created.id);
    assert_eq!(updated.schema_version, 2);
    assert_eq!(updated.config_json, "{\"x\":1}");
}

#[test]
fn get_source_returns_none_when_missing() {
    let storage = open();
    assert!(storage.get_source("missing").unwrap().is_none());
}

#[test]
fn list_sources_is_sorted_by_name() {
    let mut storage = open();
    storage.upsert_source("z", "t", "p", "{}", 1).unwrap();
    storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let names: Vec<String> = storage
        .list_sources()
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, vec!["a", "z"]);
}

#[test]
fn delete_source_reports_whether_a_row_was_removed() {
    let mut storage = open();
    storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    assert!(storage.delete_source("a").unwrap());
    assert!(!storage.delete_source("a").unwrap());
}

#[test]
fn begin_and_finish_run_round_trips_stats() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    assert!(run_id > 0);

    let stats = BatchResult {
        created: 2,
        updated: 1,
        ..Default::default()
    };
    storage
        .finish_run(
            run_id,
            "success",
            &stats,
            3,
            Some("cursor-after"),
            None,
            &["careful".to_string()],
        )
        .unwrap();

    let runs = storage.recent_runs(Some(source.id), 10).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["status"], Value::from("success"));
    assert_eq!(runs[0]["items_created"], Value::from(2));
    assert_eq!(runs[0]["items_updated"], Value::from(1));
    assert_eq!(runs[0]["warnings"], Value::from(vec!["careful"]));
    assert_eq!(runs[0]["source_name"], Value::from("a"));
}

#[test]
fn recent_runs_without_source_id_spans_all_sources() {
    let mut storage = open();
    let a = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let b = storage.upsert_source("b", "t", "p", "{}", 1).unwrap();
    storage.begin_run(a.id, "p", "incremental", None).unwrap();
    storage.begin_run(b.id, "p", "incremental", None).unwrap();
    assert_eq!(storage.recent_runs(None, 10).unwrap().len(), 2);
}

#[test]
fn reap_interrupted_runs_flips_running_to_interrupted_and_clears_locks() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    assert!(storage.acquire_lock(source.id, run_id).unwrap());

    let reaped = storage.reap_interrupted_runs().unwrap();
    assert_eq!(reaped, vec![run_id]);

    let runs = storage.recent_runs(Some(source.id), 10).unwrap();
    assert_eq!(runs[0]["status"], Value::from("interrupted"));

    // The lock was cleared, so a fresh run can acquire it.
    let new_run = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    assert!(storage.acquire_lock(source.id, new_run).unwrap());
}

#[test]
fn reap_interrupted_runs_is_a_noop_with_nothing_running() {
    let mut storage = open();
    assert!(storage.reap_interrupted_runs().unwrap().is_empty());
}

#[test]
fn save_and_load_cursor_round_trips() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();

    let cursor = Cursor {
        value: serde_json::json!({"page": 3}),
    };
    storage
        .save_cursor(
            source.id,
            Some(&cursor),
            Some("2026-01-01T00:00:00Z"),
            run_id,
        )
        .unwrap();

    let (loaded, watermark) = storage.load_cursor(source.id).unwrap();
    assert_eq!(loaded, Some(cursor));
    assert_eq!(watermark, parse_iso(Some("2026-01-01T00:00:00Z")));
}

#[test]
fn load_cursor_returns_none_for_an_unknown_source() {
    let storage = open();
    assert_eq!(storage.load_cursor(999).unwrap(), (None, None));
}

#[test]
fn save_cursor_watermark_only_advances() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();

    storage
        .save_cursor(source.id, None, Some("2026-01-05T00:00:00Z"), run_id)
        .unwrap();
    storage
        .save_cursor(source.id, None, Some("2026-01-01T00:00:00Z"), run_id)
        .unwrap();

    let (_, watermark) = storage.load_cursor(source.id).unwrap();
    assert_eq!(watermark, parse_iso(Some("2026-01-05T00:00:00Z")));
}

#[test]
fn commit_batch_saves_items_and_cursor_together() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let cursor = Cursor {
        value: serde_json::json!({"after": "x"}),
    };
    let res = storage
        .commit_batch(
            source.id,
            run_id,
            &[prepared("1", "h")],
            Some(&cursor),
            false,
            0,
        )
        .unwrap();
    assert_eq!(res.created, 1);
    let (loaded, watermark) = storage.load_cursor(source.id).unwrap();
    assert_eq!(loaded, Some(cursor));
    assert_eq!(watermark, parse_iso(Some("2026-01-02T00:00:00Z")));
}

#[test]
fn commit_batch_rolls_back_items_when_the_cursor_save_fails() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    storage
        .conn
        .execute_batch(
            "CREATE TRIGGER fail_cursor BEFORE INSERT ON sync_state
                 BEGIN SELECT RAISE(ABORT, 'boom'); END;",
        )
        .unwrap();
    let cursor = Cursor {
        value: serde_json::json!(1),
    };
    assert!(storage
        .commit_batch(
            source.id,
            run_id,
            &[prepared("1", "h")],
            Some(&cursor),
            false,
            0
        )
        .is_err());
    assert_eq!(storage.item_counts(source.id).unwrap(), (0, 0, 0));
    assert_eq!(storage.load_cursor(source.id).unwrap().0, None);
}

#[test]
fn commit_batch_with_no_items_still_advances_the_cursor() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let cursor = Cursor {
        value: serde_json::json!(2),
    };
    storage
        .commit_batch(source.id, run_id, &[], Some(&cursor), false, 0)
        .unwrap();
    assert_eq!(storage.load_cursor(source.id).unwrap().0, Some(cursor));
}

#[test]
fn run_count_starts_at_zero_and_increments() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    assert_eq!(storage.get_run_count(source.id).unwrap(), 0);
    storage.increment_run_count(source.id).unwrap();
    storage.increment_run_count(source.id).unwrap();
    assert_eq!(storage.get_run_count(source.id).unwrap(), 2);
}

#[test]
fn acquire_lock_fails_when_already_held() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    assert!(storage.acquire_lock(source.id, run_id).unwrap());
    assert!(!storage.acquire_lock(source.id, run_id).unwrap());
    storage.release_lock(source.id).unwrap();
    assert!(storage.acquire_lock(source.id, run_id).unwrap());
}

#[test]
fn integrity_check_reports_ok_on_a_fresh_database() {
    let storage = open();
    assert_eq!(storage.integrity_check().unwrap(), "ok");
}

#[test]
fn spawn_returns_none_for_an_in_memory_database() {
    let storage = open();
    assert!(storage.spawn().is_none());
}

#[test]
fn spawn_opens_a_second_connection_to_a_file_backed_database() {
    let dir = std::env::temp_dir().join(format!(
        "rusty_dbs_sqlite_storage_test_{}_{}",
        std::process::id(),
        line!()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("test.sqlite3");
    let storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    let worker = storage.spawn();
    assert!(worker.is_some());
    drop(worker);
    drop(storage);
    std::fs::remove_dir_all(&dir).ok();
}

fn prepared(external_id: &str, hash: &str) -> PreparedItem {
    PreparedItem {
        external_id: external_id.to_string(),
        item_kind: "post".to_string(),
        title: Some("Title".to_string()),
        url: Some("https://example.com".to_string()),
        body: Some("Body".to_string()),
        tags: vec!["a".to_string(), "b".to_string()],
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-02T00:00:00Z".to_string()),
        content_hash: hash.to_string(),
        raw_json: "{}".to_string(),
        deleted: false,
        media: Vec::new(),
    }
}

#[test]
fn upsert_items_with_no_items_is_a_noop() {
    let mut storage = open();
    let result = storage.upsert_items(1, 1, &[], false, 0).unwrap();
    assert_eq!(result, BatchResult::default());
}

#[test]
fn upsert_items_inserts_new_items_as_created() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let items = vec![prepared("e1", "h1"), prepared("e2", "h2")];
    let result = storage
        .upsert_items(source.id, run_id, &items, false, 0)
        .unwrap();
    assert_eq!(result.created, 2);
    assert_eq!(result.revisions, 2);
    assert_eq!(
        result.max_updated_at.as_deref(),
        Some("2026-01-02T00:00:00Z")
    );

    let live = storage.live_external_ids(source.id, None).unwrap();
    assert_eq!(live.len(), 2);
    assert!(live.contains("e1"));
}

#[test]
fn upsert_items_reports_unchanged_when_hash_is_the_same() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let item = prepared("e1", "h1");
    storage
        .upsert_items(source.id, run_id, std::slice::from_ref(&item), false, 0)
        .unwrap();
    let result = storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    assert_eq!(result.unchanged, 1);
    assert_eq!(result.created, 0);
}

#[test]
fn upsert_items_reports_updated_when_hash_changes() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1")], false, 0)
        .unwrap();
    let result = storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h2")], false, 0)
        .unwrap();
    assert_eq!(result.updated, 1);
    assert_eq!(result.revisions, 1);
}

#[test]
fn upsert_items_marks_a_native_delete_then_can_undelete() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1")], false, 0)
        .unwrap();

    let mut deleted_item = prepared("e1", "h1");
    deleted_item.deleted = true;
    let result = storage
        .upsert_items(source.id, run_id, &[deleted_item], false, 0)
        .unwrap();
    assert_eq!(result.deleted, 1);
    assert!(storage
        .live_external_ids(source.id, None)
        .unwrap()
        .is_empty());

    let result = storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h2")], false, 0)
        .unwrap();
    assert_eq!(result.undeleted, 1);
    assert!(storage
        .live_external_ids(source.id, None)
        .unwrap()
        .contains("e1"));
}

#[test]
fn upsert_items_stores_local_file_media_when_store_media_is_set() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();

    let dir = std::env::temp_dir().join(format!(
        "rusty_dbs_sqlite_storage_media_test_{}_{}",
        std::process::id(),
        line!()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let file_path = dir.join("thumb.png");
    std::fs::write(&file_path, b"fake-png-bytes").unwrap();

    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: file_path.to_string_lossy().into_owned(),
        kind: "image".to_string(),
        filename: Some("thumb.png".to_string()),
        mime: Some("image/png".to_string()),
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];

    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();

    let has_data: i64 = storage
        .conn
        .query_row("SELECT data IS NOT NULL FROM media", [], |r| r.get(0))
        .unwrap();
    assert_eq!(has_data, 1);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn upsert_items_skips_media_bytes_without_store_media() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let has_data: i64 = storage
        .conn
        .query_row("SELECT data IS NOT NULL FROM media", [], |r| r.get(0))
        .unwrap();
    assert_eq!(has_data, 0);
}

#[test]
fn upsert_items_caps_supplied_media_bytes_at_max_media_bytes() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: Some(vec![0u8; 100]),
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], true, 10)
        .unwrap();
    let (has_data, byte_size): (i64, i64) = storage
        .conn
        .query_row("SELECT data IS NOT NULL, byte_size FROM media", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(has_data, 0);
    assert_eq!(byte_size, 100);
}

#[test]
fn soft_delete_missing_removes_items_absent_from_live_ids() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    storage
        .upsert_items(
            source.id,
            run_id,
            &[prepared("e1", "h1"), prepared("e2", "h2")],
            false,
            0,
        )
        .unwrap();

    let live: HashSet<String> = ["e1".to_string()].into_iter().collect();
    let count = storage
        .soft_delete_missing(source.id, &live, run_id, None)
        .unwrap();
    assert_eq!(count, 1);

    let remaining = storage.live_external_ids(source.id, None).unwrap();
    assert_eq!(remaining, live);
}

#[test]
fn soft_delete_missing_is_idempotent_on_a_second_pass() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1")], false, 0)
        .unwrap();
    let empty: HashSet<String> = HashSet::new();
    assert_eq!(
        storage
            .soft_delete_missing(source.id, &empty, run_id, None)
            .unwrap(),
        1
    );
    assert_eq!(
        storage
            .soft_delete_missing(source.id, &empty, run_id, None)
            .unwrap(),
        0
    );
}

#[test]
fn live_external_ids_filters_by_tag_when_given() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut tagged = prepared("e1", "h1");
    tagged.tags = vec!["keep".to_string()];
    let untagged = prepared("e2", "h2");
    storage
        .upsert_items(source.id, run_id, &[tagged, untagged], false, 0)
        .unwrap();

    let all = storage.live_external_ids(source.id, None).unwrap();
    assert_eq!(all.len(), 2);
    let only_tagged = storage.live_external_ids(source.id, Some("keep")).unwrap();
    assert_eq!(only_tagged, ["e1".to_string()].into_iter().collect());
}

#[test]
fn soft_delete_missing_with_tag_only_touches_tagged_items() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut tagged = prepared("e1", "h1");
    tagged.tags = vec!["sweep".to_string()];
    let untagged = prepared("e2", "h2");
    storage
        .upsert_items(source.id, run_id, &[tagged, untagged], false, 0)
        .unwrap();

    let empty: HashSet<String> = HashSet::new();
    let count = storage
        .soft_delete_missing(source.id, &empty, run_id, Some("sweep"))
        .unwrap();
    assert_eq!(count, 1);
    let remaining = storage.live_external_ids(source.id, None).unwrap();
    assert_eq!(remaining, ["e2".to_string()].into_iter().collect());
}

fn seeded_storage() -> (SqliteStorage, SourceRecord, i64) {
    let mut storage = open();
    let source = storage
        .upsert_source("a", "raindrop", "p", "{}", 1)
        .unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.title = Some("Hello World".to_string());
    item.body = Some("a body about cats".to_string());
    storage
        .upsert_items(source.id, run_id, &[item, prepared("e2", "h2")], false, 0)
        .unwrap();
    (storage, source, run_id)
}

#[test]
fn iter_items_returns_every_matching_item_with_raw() {
    let (storage, source, _) = seeded_storage();
    let rows: Vec<ItemRow> = storage
        .iter_items(&ExportQuery::default())
        .unwrap()
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["source"], Value::from("a"));
    assert!(rows.iter().all(|r| r.contains_key("raw")));

    let scoped = ExportQuery {
        sources: Some(vec![source.name.clone()]),
        ..Default::default()
    };
    assert_eq!(storage.iter_items(&scoped).unwrap().count(), 2);
    let none = ExportQuery {
        sources: Some(vec!["nonexistent".to_string()]),
        ..Default::default()
    };
    assert_eq!(storage.iter_items(&none).unwrap().count(), 0);
}

#[test]
fn iter_items_excludes_deleted_unless_include_deleted_is_set() {
    let (mut storage, source, run_id) = seeded_storage();
    let mut deleted = prepared("e1", "h1");
    deleted.deleted = true;
    storage
        .upsert_items(source.id, run_id, &[deleted], false, 0)
        .unwrap();

    let live_only = storage.iter_items(&ExportQuery::default()).unwrap().count();
    assert_eq!(live_only, 1);

    let with_deleted = ExportQuery {
        include_deleted: true,
        ..Default::default()
    };
    assert_eq!(storage.iter_items(&with_deleted).unwrap().count(), 2);
}

#[test]
fn iter_items_filters_by_multiple_source_names() {
    let mut storage = open();
    let a = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_a = storage.begin_run(a.id, "p", "incremental", None).unwrap();
    storage
        .upsert_items(a.id, run_a, &[prepared("e1", "h1")], false, 0)
        .unwrap();
    let b = storage.upsert_source("b", "t", "p", "{}", 1).unwrap();
    let run_b = storage.begin_run(b.id, "p", "incremental", None).unwrap();
    storage
        .upsert_items(b.id, run_b, &[prepared("e2", "h2")], false, 0)
        .unwrap();
    storage.upsert_source("c", "t", "p", "{}", 1).unwrap();

    let both = ExportQuery {
        sources: Some(vec!["a".to_string(), "b".to_string()]),
        ..Default::default()
    };
    assert_eq!(storage.iter_items(&both).unwrap().count(), 2);

    let just_a = ExportQuery {
        sources: Some(vec!["a".to_string()]),
        ..Default::default()
    };
    assert_eq!(storage.iter_items(&just_a).unwrap().count(), 1);

    let none = ExportQuery {
        sources: Some(vec![]),
        ..Default::default()
    };
    assert_eq!(
        storage.iter_items(&none).unwrap().count(),
        2,
        "an empty (not None) sources list means every source, same as the reference's falsy-list check"
    );
}

#[test]
fn iter_items_filters_by_item_types() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut post = prepared("e1", "h1");
    post.item_kind = "post".to_string();
    let mut comment = prepared("e2", "h2");
    comment.item_kind = "comment".to_string();
    storage
        .upsert_items(source.id, run_id, &[post, comment], false, 0)
        .unwrap();

    let posts_only = ExportQuery {
        item_types: Some(vec!["post".to_string()]),
        ..Default::default()
    };
    let rows: Vec<ItemRow> = storage.iter_items(&posts_only).unwrap().collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["item_kind"], Value::from("post"));
}

#[test]
fn iter_items_filters_by_since_updated_and_until_updated() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut early = prepared("e1", "h1");
    early.item_updated_at = Some("2026-01-01T00:00:00Z".to_string());
    let mut late = prepared("e2", "h2");
    late.item_updated_at = Some("2026-06-01T00:00:00Z".to_string());
    storage
        .upsert_items(source.id, run_id, &[early, late], false, 0)
        .unwrap();

    let since = ExportQuery {
        since_updated: parse_iso(Some("2026-03-01T00:00:00Z")),
        ..Default::default()
    };
    let rows: Vec<ItemRow> = storage.iter_items(&since).unwrap().collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["external_id"], Value::from("e2"));

    let until = ExportQuery {
        until_updated: parse_iso(Some("2026-03-01T00:00:00Z")),
        ..Default::default()
    };
    let rows: Vec<ItemRow> = storage.iter_items(&until).unwrap().collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["external_id"], Value::from("e1"));
}

#[test]
fn iter_items_respects_the_include_raw_toggle() {
    let (storage, _, _) = seeded_storage();
    let with_raw = ExportQuery::default();
    assert!(with_raw.include_raw);
    let rows: Vec<ItemRow> = storage.iter_items(&with_raw).unwrap().collect();
    assert!(rows[0].contains_key("raw"));

    let without_raw = ExportQuery {
        include_raw: false,
        ..Default::default()
    };
    let rows: Vec<ItemRow> = storage.iter_items(&without_raw).unwrap().collect();
    assert!(!rows[0].contains_key("raw"));
}

#[test]
fn iter_revisions_respects_the_include_raw_toggle() {
    let (storage, _, _) = seeded_storage();
    let rows: Vec<ItemRow> = storage
        .iter_revisions(&ExportQuery::default())
        .unwrap()
        .collect();
    assert!(rows[0].contains_key("raw"));

    let without_raw = ExportQuery {
        include_raw: false,
        ..Default::default()
    };
    let rows: Vec<ItemRow> = storage.iter_revisions(&without_raw).unwrap().collect();
    assert!(!rows[0].contains_key("raw"));
}

#[test]
fn iter_revisions_lists_every_revision_across_a_batch() {
    let (mut storage, source, run_id) = seeded_storage();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1-updated")], false, 0)
        .unwrap();
    let revisions: Vec<ItemRow> = storage
        .iter_revisions(&ExportQuery::default())
        .unwrap()
        .collect();
    // e1 has 2 revisions (created, updated), e2 has 1 (created).
    assert_eq!(revisions.len(), 3);
}

#[test]
fn iter_media_blobs_only_yields_rows_with_archived_bytes() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: Some(b"bytes".to_vec()),
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();
    let blobs: Vec<ItemRow> = storage
        .iter_media_blobs(&ExportQuery::default())
        .unwrap()
        .collect();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0]["external_id"], Value::from("e1"));
}

#[test]
fn item_counts_reports_total_live_and_deleted() {
    let (mut storage, source, run_id) = seeded_storage();
    let mut deleted = prepared("e1", "h1");
    deleted.deleted = true;
    storage
        .upsert_items(source.id, run_id, &[deleted], false, 0)
        .unwrap();
    assert_eq!(storage.item_counts(source.id).unwrap(), (2, 1, 1));
}

#[test]
fn browse_items_paginates_and_reports_total() {
    let (storage, _, _) = seeded_storage();
    let (rows, total) = storage
        .browse_items(&ExportQuery::default(), None, 1, 0)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(total, 2);
}

#[test]
fn browse_items_text_search_matches_title_or_body() {
    let (storage, _, _) = seeded_storage();
    let (rows, total) = storage
        .browse_items(&ExportQuery::default(), Some("cats"), 10, 0)
        .unwrap();
    assert_eq!(total, 1);
    assert_eq!(rows[0]["external_id"], Value::from("e1"));

    let (_, none_total) = storage
        .browse_items(&ExportQuery::default(), Some("nonexistent"), 10, 0)
        .unwrap();
    assert_eq!(none_total, 0);
}

#[test]
fn fts5_is_enabled_on_a_fresh_in_memory_database() {
    let storage = open();
    assert!(storage.fts_enabled);
}

#[test]
fn fts_match_query_quotes_tokens_and_prefix_matches_the_last_one() {
    assert_eq!(fts_match_query("hello world"), "\"hello\" \"world\"*");
    assert_eq!(fts_match_query("hell"), "\"hell\"*");
    assert_eq!(fts_match_query(""), "\"\"");
    assert_eq!(fts_match_query("say \"hi\""), "\"say\" \"\"\"hi\"\"\"*");
}

#[test]
fn browse_items_fts_search_is_case_insensitive_and_prefix_matches() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.title = Some("Hello World".to_string());
    item.body = None;
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();

    let (_, total) = storage
        .browse_items(&ExportQuery::default(), Some("hel"), 10, 0)
        .unwrap();
    assert_eq!(total, 1);
    let (_, total_ci) = storage
        .browse_items(&ExportQuery::default(), Some("WORLD"), 10, 0)
        .unwrap();
    assert_eq!(total_ci, 1);
}

#[test]
fn browse_items_fts_search_requires_every_token() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.title = Some("Hello World".to_string());
    item.body = None;
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();

    let (_, total) = storage
        .browse_items(&ExportQuery::default(), Some("hello goodbye"), 10, 0)
        .unwrap();
    assert_eq!(total, 0);
}

#[test]
fn browse_items_fts_index_stays_in_sync_after_a_title_update() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.title = Some("Alpha".to_string());
    item.body = None;
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let (_, before) = storage
        .browse_items(&ExportQuery::default(), Some("alpha"), 10, 0)
        .unwrap();
    assert_eq!(before, 1);

    let mut updated = prepared("e1", "h2");
    updated.title = Some("Beta".to_string());
    updated.body = None;
    storage
        .upsert_items(source.id, run_id, &[updated], false, 0)
        .unwrap();

    let (_, old_term) = storage
        .browse_items(&ExportQuery::default(), Some("alpha"), 10, 0)
        .unwrap();
    assert_eq!(old_term, 0);
    let (_, new_term) = storage
        .browse_items(&ExportQuery::default(), Some("beta"), 10, 0)
        .unwrap();
    assert_eq!(new_term, 1);
}

fn browse_thumbnail_for_video_link(video_link: &str) -> Option<String> {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.raw_json = serde_json::json!({"videoLink": video_link}).to_string();
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&ExportQuery::default(), None, 10, 0)
        .unwrap();
    rows[0]["thumbnail"].as_str().map(str::to_string)
}

#[test]
fn browse_items_thumbnail_falls_back_to_a_youtube_video_link() {
    let link = "https://youtu.be/dQw4w9WgXcQ";
    assert_eq!(
        browse_thumbnail_for_video_link(link),
        Some(link.to_string())
    );
}

#[test]
fn browse_items_thumbnail_falls_back_to_a_loom_video_link() {
    let link = "https://www.loom.com/share/abc123";
    assert_eq!(
        browse_thumbnail_for_video_link(link),
        Some(link.to_string())
    );
}

#[test]
fn browse_items_thumbnail_falls_back_to_a_vimeo_video_link() {
    let link = "https://vimeo.com/123456789";
    assert_eq!(
        browse_thumbnail_for_video_link(link),
        Some(link.to_string())
    );
}

#[test]
fn browse_items_thumbnail_is_none_without_image_media_or_a_recognized_video_link() {
    assert_eq!(
        browse_thumbnail_for_video_link("https://example.com/not-a-video"),
        None
    );
}

#[test]
fn browse_items_thumbnail_prefers_image_media_over_a_video_link() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    item.raw_json = serde_json::json!({"videoLink": "https://youtu.be/x"}).to_string();
    let media = MediaRef {
        url: "https://example.com/cover.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&ExportQuery::default(), None, 10, 0)
        .unwrap();
    assert_eq!(
        rows[0]["thumbnail"],
        Value::from("https://example.com/cover.png")
    );
}

/// Regression: the Library table's `MEDIA` column (and the CLI's
/// `items` `[N media]` suffix, same `media_count` field) must count
/// *stored* media, matching the summary metrics card's `WHERE data
/// IS NOT NULL` — not every declared `media` entry regardless of
/// whether bytes were ever downloaded (`store_media` off, the
/// default, leaves every entry declared-but-empty).
#[test]
fn browse_items_media_count_excludes_declared_but_unstored_media() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/cover.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&ExportQuery::default(), None, 10, 0)
        .unwrap();
    assert_eq!(rows[0]["media_count"], Value::from(0));
}

#[test]
fn browse_items_media_count_counts_media_with_stored_bytes() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/cover.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: Some(b"fake-png-bytes".to_vec()),
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&ExportQuery::default(), None, 10, 0)
        .unwrap();
    assert_eq!(rows[0]["media_count"], Value::from(1));
}

#[test]
fn get_item_includes_media_and_full_raw_payload() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();

    let (rows, _) = storage
        .browse_items(&ExportQuery::default(), None, 10, 0)
        .unwrap();
    let id = rows[0]["id"].as_i64().unwrap();

    let fetched = storage.get_item(id).unwrap().unwrap();
    assert_eq!(fetched["external_id"], Value::from("e1"));
    assert_eq!(fetched["media"].as_array().unwrap().len(), 1);
}

#[test]
fn get_item_returns_none_for_an_unknown_id() {
    let storage = open();
    assert!(storage.get_item(999).unwrap().is_none());
}

#[test]
fn get_media_blob_round_trips_archived_bytes() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: Some("x.png".to_string()),
        mime: Some("image/png".to_string()),
        data: Some(b"hello".to_vec()),
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();

    let media_id: i64 = storage
        .conn
        .query_row("SELECT id FROM media", [], |r| r.get(0))
        .unwrap();
    let blob = storage.get_media_blob(media_id).unwrap().unwrap();
    assert_eq!(blob["filename"], Value::from("x.png"));
    assert_eq!(
        blob["data"],
        serde_json::to_value(b"hello".to_vec()).unwrap()
    );
}

#[test]
fn get_media_blob_returns_none_when_bytes_were_never_archived() {
    let mut storage = open();
    let source = storage.upsert_source("a", "t", "p", "{}", 1).unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let mut item = prepared("e1", "h1");
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    item.media = vec![serde_json::to_value(&media).unwrap()];
    storage
        .upsert_items(source.id, run_id, &[item], false, 0)
        .unwrap();
    let media_id: i64 = storage
        .conn
        .query_row("SELECT id FROM media", [], |r| r.get(0))
        .unwrap();
    assert!(storage.get_media_blob(media_id).unwrap().is_none());
}

#[test]
fn metrics_aggregates_by_source_and_kind() {
    let (storage, _, _) = seeded_storage();
    let metrics = storage.metrics().unwrap();
    let by_source_kind = metrics["by_source_kind"].as_array().unwrap();
    assert_eq!(by_source_kind.len(), 1);
    assert_eq!(by_source_kind[0]["total"], Value::from(2));
    assert_eq!(by_source_kind[0]["live"], Value::from(2));
    assert_eq!(metrics["revision_count"], Value::from(2));
}

#[test]
fn maintain_reports_wal_checkpoint_and_optimize_without_vacuum() {
    let (mut storage, _, _) = seeded_storage();
    let report = storage.maintain(false).unwrap();
    assert_eq!(report["optimized"], Value::from(true));
    assert_eq!(report["vacuumed"], Value::from(false));
    assert!(report.contains_key("size_before"));
}

#[test]
fn maintain_with_vacuum_reports_vacuumed_true() {
    let (mut storage, _, _) = seeded_storage();
    let report = storage.maintain(true).unwrap();
    assert_eq!(report["vacuumed"], Value::from(true));
}

#[test]
fn prune_revisions_keeps_only_the_newest_n_and_is_a_noop_at_zero() {
    let (mut storage, source, run_id) = seeded_storage();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1-v2")], false, 0)
        .unwrap();
    storage
        .upsert_items(source.id, run_id, &[prepared("e1", "h1-v3")], false, 0)
        .unwrap();
    // e1 now has 3 revisions, e2 has 1 — 4 total.
    assert_eq!(storage.prune_revisions(source.id, 0).unwrap(), 0);
    let pruned = storage.prune_revisions(source.id, 1).unwrap();
    assert_eq!(pruned, 2); // e1's two oldest revisions removed
    let remaining: i64 = storage
        .conn
        .query_row("SELECT COUNT(*) FROM item_revisions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 2); // e1's newest + e2's only revision
}

#[test]
fn vacuum_into_writes_a_snapshot_and_refuses_an_existing_target() {
    let (storage, _, _) = seeded_storage();
    let dir = std::env::temp_dir().join(format!(
        "rusty_dbs_sqlite_storage_vacuum_test_{}_{}",
        std::process::id(),
        line!()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let dest = dir.join("snapshot.sqlite3");

    let size = storage.vacuum_into(&dest).unwrap();
    assert!(size > 0);
    assert!(dest.exists());

    let err = storage.vacuum_into(&dest).unwrap_err();
    assert!(err.to_string().contains("already exists"));
    std::fs::remove_dir_all(&dir).ok();
}
