//! Row-to-`ItemRow`/`SourceRecord` mappers.

use super::*;

pub(super) fn row_to_source(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceRecord> {
    Ok(SourceRecord {
        id: row.get("id")?,
        name: row.get("name")?,
        type_: row.get("type")?,
        plugin_id: row.get("plugin_id")?,
        config_json: row.get("config_json")?,
        schema_version: row.get::<_, i64>("schema_version")? as u32,
        enabled: row.get::<_, i64>("enabled")? != 0,
        created_at: row.get("created_at")?,
    })
}

pub(super) fn row_to_run(row: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    let mut out: ItemRow = HashMap::new();
    out.insert("id".to_string(), Value::from(row.get::<_, i64>("id")?));
    out.insert(
        "source_id".to_string(),
        Value::from(row.get::<_, i64>("source_id")?),
    );
    out.insert(
        "source_name".to_string(),
        Value::from(row.get::<_, String>("source_name")?),
    );
    out.insert(
        "plugin_id".to_string(),
        Value::from(row.get::<_, String>("plugin_id")?),
    );
    out.insert(
        "status".to_string(),
        Value::from(row.get::<_, String>("status")?),
    );
    out.insert(
        "mode".to_string(),
        Value::from(row.get::<_, String>("mode")?),
    );
    out.insert(
        "started_at".to_string(),
        Value::from(row.get::<_, String>("started_at")?),
    );
    out.insert(
        "finished_at".to_string(),
        opt_string(row.get::<_, Option<String>>("finished_at")?),
    );
    out.insert(
        "items_seen".to_string(),
        Value::from(row.get::<_, i64>("items_seen")?),
    );
    out.insert(
        "items_created".to_string(),
        Value::from(row.get::<_, i64>("items_created")?),
    );
    out.insert(
        "items_updated".to_string(),
        Value::from(row.get::<_, i64>("items_updated")?),
    );
    out.insert(
        "items_unchanged".to_string(),
        Value::from(row.get::<_, i64>("items_unchanged")?),
    );
    out.insert(
        "items_deleted".to_string(),
        Value::from(row.get::<_, i64>("items_deleted")?),
    );
    out.insert(
        "items_undeleted".to_string(),
        Value::from(row.get::<_, i64>("items_undeleted")?),
    );
    out.insert(
        "revisions".to_string(),
        Value::from(row.get::<_, i64>("revisions")?),
    );
    out.insert(
        "cursor_before".to_string(),
        opt_string(row.get::<_, Option<String>>("cursor_before")?),
    );
    out.insert(
        "cursor_after".to_string(),
        opt_string(row.get::<_, Option<String>>("cursor_after")?),
    );
    out.insert(
        "error".to_string(),
        opt_string(row.get::<_, Option<String>>("error")?),
    );
    let warnings_raw: Option<String> = row.get("warnings")?;
    let warnings = match warnings_raw {
        Some(s) => serde_json::from_str::<Value>(&s).unwrap_or(Value::Array(Vec::new())),
        None => Value::Array(Vec::new()),
    };
    out.insert("warnings".to_string(), warnings);
    out.insert(
        "duration_ms".to_string(),
        match row.get::<_, Option<i64>>("duration_ms")? {
            Some(v) => Value::from(v),
            None => Value::Null,
        },
    );
    out.insert(
        "items_failed".to_string(),
        Value::from(row.get::<_, i64>("items_failed")?),
    );
    Ok(out)
}

pub(super) fn opt_string(v: Option<String>) -> Value {
    match v {
        Some(s) => Value::from(s),
        None => Value::Null,
    }
}

/// Mirrors the reference's `_row_to_item` — `include_raw` matches
/// `ExportQuery::include_raw` (an export run with `--no-raw` omits the
/// `raw` payload; `get_item`, which has no query, always passes `true`).
pub(super) fn row_to_item(
    include_raw: bool,
) -> impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    move |row: &rusqlite::Row<'_>| {
        let mut out = ItemRow::new();
        out.insert(
            "source".to_string(),
            Value::from(row.get::<_, String>("source_name")?),
        );
        out.insert(
            "type".to_string(),
            Value::from(row.get::<_, String>("source_type")?),
        );
        out.insert(
            "external_id".to_string(),
            Value::from(row.get::<_, String>("external_id")?),
        );
        out.insert(
            "item_kind".to_string(),
            Value::from(row.get::<_, String>("item_kind")?),
        );
        out.insert("title".to_string(), opt_string(row.get("title")?));
        out.insert("url".to_string(), opt_string(row.get("url")?));
        out.insert("body".to_string(), opt_string(row.get("body")?));
        let tags_json: String = row.get("tags_json")?;
        out.insert(
            "tags".to_string(),
            serde_json::from_str(&tags_json).unwrap_or(Value::Array(Vec::new())),
        );
        out.insert(
            "created_at".to_string(),
            opt_string(row.get("item_created_at")?),
        );
        out.insert(
            "updated_at".to_string(),
            opt_string(row.get("item_updated_at")?),
        );
        out.insert(
            "content_hash".to_string(),
            Value::from(row.get::<_, String>("content_hash")?),
        );
        out.insert(
            "revision".to_string(),
            Value::from(row.get::<_, i64>("revision")?),
        );
        out.insert(
            "first_seen_at".to_string(),
            Value::from(row.get::<_, String>("first_seen_at")?),
        );
        out.insert(
            "last_seen_at".to_string(),
            Value::from(row.get::<_, String>("last_seen_at")?),
        );
        out.insert(
            "last_changed_at".to_string(),
            Value::from(row.get::<_, String>("last_changed_at")?),
        );
        out.insert(
            "deleted".to_string(),
            Value::from(row.get::<_, i64>("deleted")? != 0),
        );
        out.insert("deleted_at".to_string(), opt_string(row.get("deleted_at")?));
        if include_raw {
            let raw_json: String = row.get("raw_json")?;
            out.insert(
                "raw".to_string(),
                serde_json::from_str(&raw_json).unwrap_or(Value::Null),
            );
        }
        Ok(out)
    }
}

/// Mirrors the reference's `_row_to_item` revision-row shape used by
/// `iter_revisions` — a lighter projection than `row_to_item`.
/// `include_raw` matches `ExportQuery::include_raw`.
pub(super) fn row_to_revision(
    include_raw: bool,
) -> impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    move |row: &rusqlite::Row<'_>| {
        let mut out = ItemRow::new();
        out.insert(
            "source".to_string(),
            Value::from(row.get::<_, String>("source_name")?),
        );
        out.insert(
            "type".to_string(),
            Value::from(row.get::<_, String>("source_type")?),
        );
        out.insert(
            "external_id".to_string(),
            Value::from(row.get::<_, String>("external_id")?),
        );
        out.insert(
            "item_kind".to_string(),
            Value::from(row.get::<_, String>("item_kind")?),
        );
        out.insert(
            "revision".to_string(),
            Value::from(row.get::<_, i64>("revision")?),
        );
        out.insert(
            "content_hash".to_string(),
            Value::from(row.get::<_, String>("content_hash")?),
        );
        out.insert(
            "change_kind".to_string(),
            Value::from(row.get::<_, String>("change_kind")?),
        );
        out.insert(
            "captured_at".to_string(),
            Value::from(row.get::<_, String>("captured_at")?),
        );
        out.insert("title".to_string(), opt_string(row.get("title")?));
        if include_raw {
            let raw_json: String = row.get("raw_json")?;
            out.insert(
                "raw".to_string(),
                serde_json::from_str(&raw_json).unwrap_or(Value::Null),
            );
        }
        Ok(out)
    }
}

/// Mirrors the reference's `iter_media_blobs` row shape. `data` is
/// encoded as a JSON array of byte values — see the module doc-comment
/// on why (no binary variant in `ItemRow`, no new dependency for it).
pub(super) fn row_to_media_blob(row: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    let mut out = ItemRow::new();
    out.insert(
        "source".to_string(),
        Value::from(row.get::<_, String>("source_name")?),
    );
    out.insert(
        "external_id".to_string(),
        Value::from(row.get::<_, String>("external_id")?),
    );
    out.insert("filename".to_string(), opt_string(row.get("filename")?));
    out.insert(
        "kind".to_string(),
        Value::from(row.get::<_, String>("kind")?),
    );
    out.insert("mime".to_string(), opt_string(row.get("mime")?));
    out.insert("sha256".to_string(), opt_string(row.get("sha256")?));
    out.insert(
        "byte_size".to_string(),
        match row.get::<_, Option<i64>>("byte_size")? {
            Some(v) => Value::from(v),
            None => Value::Null,
        },
    );
    let data: Vec<u8> = row.get("data")?;
    out.insert(
        "data".to_string(),
        serde_json::to_value(&data).unwrap_or(Value::Null),
    );
    Ok(out)
}

/// Lighter item shape for the paginated browse listing (no raw payload)
/// — mirrors the reference's `_row_to_browse_item`, including its
/// video-link thumbnail fallback (see `thumb_url`'s `COALESCE` in
/// `try_browse_items`, #48).
pub(super) fn row_to_browse_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    let mut out = ItemRow::new();
    out.insert("id".to_string(), Value::from(row.get::<_, i64>("id")?));
    out.insert(
        "source".to_string(),
        Value::from(row.get::<_, String>("source_name")?),
    );
    out.insert(
        "type".to_string(),
        Value::from(row.get::<_, String>("source_type")?),
    );
    out.insert(
        "external_id".to_string(),
        Value::from(row.get::<_, String>("external_id")?),
    );
    out.insert(
        "item_kind".to_string(),
        Value::from(row.get::<_, String>("item_kind")?),
    );
    out.insert("title".to_string(), opt_string(row.get("title")?));
    out.insert("url".to_string(), opt_string(row.get("url")?));
    out.insert(
        "created_at".to_string(),
        opt_string(row.get("item_created_at")?),
    );
    out.insert(
        "updated_at".to_string(),
        opt_string(row.get("item_updated_at")?),
    );
    out.insert(
        "revision".to_string(),
        Value::from(row.get::<_, i64>("revision")?),
    );
    out.insert(
        "deleted".to_string(),
        Value::from(row.get::<_, i64>("deleted")? != 0),
    );
    out.insert("deleted_at".to_string(), opt_string(row.get("deleted_at")?));
    out.insert(
        "media_count".to_string(),
        Value::from(row.get::<_, i64>("media_count")?),
    );
    let tags_json: String = row.get("tags_json")?;
    out.insert(
        "tags".to_string(),
        serde_json::from_str(&tags_json).unwrap_or(Value::Array(Vec::new())),
    );
    out.insert("thumbnail".to_string(), opt_string(row.get("thumb_url")?));
    Ok(out)
}
