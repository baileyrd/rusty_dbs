//! `WHERE`-clause and FTS query builders.

use super::*;

/// Restricts a query to items carrying a given tag (`tags_json` is a JSON
/// array of strings) — the storage half of a tag-scoped reconcile sweep.
/// Every call site binds the tag as the query's second parameter (`?2`).
pub(super) const TAG_FILTER: &str =
    " AND EXISTS (SELECT 1 FROM json_each(items.tags_json) WHERE json_each.value = ?2)";

/// Builds a `WHERE`-ready clause (always starting `1=1`, so callers can
/// unconditionally append `AND ...`) and its bound parameters from an
/// [`ExportQuery`], aliasing the `items` table as `i`. Mirrors the
/// reference's `_build_filter`, narrowed to the fields this port's
/// simplified `ExportQuery` placeholder actually has (see #11's
/// module doc-comment on why it's a placeholder).
pub(super) fn build_filter(query: &ExportQuery) -> (String, Vec<SqlValue>) {
    let mut clauses = vec!["1=1".to_string()];
    let mut params: Vec<SqlValue> = Vec::new();
    if let Some(sources) = &query.sources {
        if !sources.is_empty() {
            let placeholders = vec!["?"; sources.len()].join(",");
            clauses.push(format!("s.name IN ({placeholders})"));
            params.extend(sources.iter().cloned().map(SqlValue::Text));
        }
    }
    if let Some(item_types) = &query.item_types {
        if !item_types.is_empty() {
            let placeholders = vec!["?"; item_types.len()].join(",");
            clauses.push(format!("i.item_kind IN ({placeholders})"));
            params.extend(item_types.iter().cloned().map(SqlValue::Text));
        }
    }
    if let Some(tags) = &query.tags {
        if !tags.is_empty() {
            let placeholders = vec!["?"; tags.len()].join(",");
            clauses.push(format!(
                "EXISTS (SELECT 1 FROM json_each(i.tags_json) WHERE json_each.value IN ({placeholders}))"
            ));
            params.extend(tags.iter().cloned().map(SqlValue::Text));
        }
    }
    if let Some(since) = query.since {
        clauses.push("i.item_created_at >= ?".to_string());
        params.push(SqlValue::Text(iso_z(since)));
    }
    if let Some(until) = query.until {
        clauses.push("i.item_created_at <= ?".to_string());
        params.push(SqlValue::Text(iso_z(until)));
    }
    if let Some(since_updated) = query.since_updated {
        clauses.push("i.item_updated_at >= ?".to_string());
        params.push(SqlValue::Text(iso_z(since_updated)));
    }
    if let Some(until_updated) = query.until_updated {
        clauses.push("i.item_updated_at <= ?".to_string());
        params.push(SqlValue::Text(iso_z(until_updated)));
    }
    if !query.include_deleted {
        clauses.push("i.deleted = 0".to_string());
    }
    (clauses.join(" AND "), params)
}

/// Escapes SQL `LIKE` wildcards in free-text search input (paired with
/// `ESCAPE '\\'`).
pub(super) fn like_pattern(text: &str) -> String {
    let escaped = text
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    format!("%{escaped}%")
}

/// A safe FTS5 `MATCH` expression built from free user text.
///
/// Each whitespace token becomes a quoted phrase (so MATCH operators
/// like `AND`/`NOT`/`*`/`:` in user input can't change the query's
/// meaning), implicitly ANDed; the final token gets a `*` prefix-match
/// so typing "hell" still finds "Hello". Embedded quotes are doubled per
/// FTS5 escaping rules. Matches the reference's `_fts_match_query`.
pub(super) fn fts_match_query(text: &str) -> String {
    let tokens: Vec<String> = text
        .split_whitespace()
        .map(|t| t.replace('"', "\"\""))
        .collect();
    if tokens.is_empty() {
        return "\"\"".to_string();
    }
    let mut quoted: Vec<String> = tokens.iter().map(|t| format!("\"{t}\"")).collect();
    let last = quoted.len() - 1;
    quoted[last].push('*');
    quoted.join(" ")
}
