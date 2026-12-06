//! Append-only JSONL ledger: one line per settled item, so a batch
//! resumes where it stopped and never refetches a done key.
//!
//! Lines are keyed by [`ItemKey`], written as `"key":"<source>/<id>"`.
//! Lines from before #1663 hold a bare Raindrop `"id"` number and are read
//! as `raindrop/<id>`, so an existing ledger is never rewritten.
//!
//! Each line is written whole and synced before the next item starts.
//! A crash can leave at most one torn last line; loading skips it (and
//! reports it), and the next append starts on a fresh line.

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use chrono::{DateTime, Utc};
use dbs_clip::{FetchPath, ItemKey, SourceKind};
use serde::{Deserialize, Serialize};
use url::Url;

/// How an item settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Clipped and written.
    Done,
    /// Every fetch path failed, or clipping failed; retried next run.
    Failed,
    /// Deliberately not clipped (duplicate, PDF, invalid link); final,
    /// unless the entry is [`Entry::incomplete`].
    Skipped,
    /// Its note was deleted by retention (a followed-subreddit thread
    /// past its 90 days, #1666); final, and it no longer owns a URL or a
    /// body hash, so a later save of the same page is ingested afresh.
    Expired,
}

/// One ledger line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    #[serde(alias = "id", with = "key_serde")]
    pub key: ItemKey,
    pub status: Status,
    /// The link as saved; `None` for a document, which has no page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Where the live link landed after redirects, tracking parameters
    /// removed. Absent on lines written before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_url: Option<String>,
    #[serde(
        default,
        with = "fetch_path_serde",
        skip_serializing_if = "Option::is_none"
    )]
    pub fetch_path: Option<FetchPath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
    pub at: DateTime<Utc>,
    /// Why it failed or was skipped (the whole fetch chain on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(
        default,
        with = "key_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub duplicate_of: Option<ItemKey>,
    /// A skipped item whose note was written without its main content
    /// (a video with no captions yet, a metadata-only video; #1667,
    /// #1668): not settled, so a later run that can do better retries it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete: bool,
}

/// What loading found.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LoadReport {
    pub entries: usize,
    /// Lines that did not parse (a torn last line after a crash).
    pub unreadable: usize,
}

/// The ledger file plus the state replayed from it.
pub struct Ledger {
    /// `None` for a read-only (dry-run) ledger.
    file: Option<File>,
    settled: HashMap<ItemKey, Status>,
    /// Keys whose latest entry is [`Entry::incomplete`].
    incomplete: HashSet<ItemKey>,
    /// Keys in the order their lines were written, for
    /// [`Ledger::recent_settled`].
    order: Vec<ItemKey>,
    /// Normalised URL to the key that owns it (done, or claimed this run).
    url_owner: HashMap<String, ItemKey>,
    /// Body hash to the done key that has it.
    hash_owner: HashMap<String, ItemKey>,
    /// When each key whose latest entry is done was recorded done.
    done_at: HashMap<ItemKey, DateTime<Utc>>,
    /// Keys whose latest entry is a duplicate, to the key they duplicate.
    duplicate_of: HashMap<ItemKey, ItemKey>,
}

impl Ledger {
    /// Opens (creating it and its folder if needed) the ledger for
    /// appending.
    pub fn open(path: &Path) -> io::Result<(Self, LoadReport)> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        if !text.is_empty() && !text.ends_with('\n') {
            file.write_all(b"\n")?;
            file.sync_data()?;
        }
        let (mut ledger, report) = Self::replay(&text);
        ledger.file = Some(file);
        Ok((ledger, report))
    }

    /// Loads the ledger without writing (a missing file is empty).
    pub fn read_only(path: &Path) -> io::Result<(Self, LoadReport)> {
        match std::fs::read_to_string(path) {
            Ok(text) => Ok(Self::replay(&text)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Self::replay("")),
            Err(e) => Err(e),
        }
    }

    fn replay(text: &str) -> (Self, LoadReport) {
        let mut ledger = Ledger {
            file: None,
            settled: HashMap::new(),
            incomplete: HashSet::new(),
            order: Vec::new(),
            url_owner: HashMap::new(),
            hash_owner: HashMap::new(),
            done_at: HashMap::new(),
            duplicate_of: HashMap::new(),
        };
        let mut report = LoadReport::default();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            match serde_json::from_str::<Entry>(line) {
                Ok(entry) => {
                    ledger.apply(&entry);
                    report.entries += 1;
                }
                Err(_) => report.unreadable += 1,
            }
        }
        (ledger, report)
    }

    /// Later lines win: a failed key that later succeeds is done. A failed
    /// key gives up the URL it claimed, so a later save of the same page
    /// can still be tried.
    fn apply(&mut self, entry: &Entry) {
        self.settled.insert(entry.key.clone(), entry.status);
        if entry.incomplete {
            self.incomplete.insert(entry.key.clone());
        } else {
            self.incomplete.remove(&entry.key);
        }
        self.order.push(entry.key.clone());
        match &entry.duplicate_of {
            Some(owner) => self.duplicate_of.insert(entry.key.clone(), owner.clone()),
            None => self.duplicate_of.remove(&entry.key),
        };
        if matches!(entry.status, Status::Failed | Status::Expired) {
            self.url_owner.retain(|_, owner| *owner != entry.key);
        }
        if entry.status == Status::Expired {
            self.hash_owner.retain(|_, owner| *owner != entry.key);
        }
        if entry.status != Status::Done {
            self.done_at.remove(&entry.key);
            return;
        }
        self.done_at.insert(entry.key.clone(), entry.at);
        // A resolved URL identifies the page only when the live page itself
        // was clipped; a fallback after a login or consent redirect says
        // nothing about where that redirect landed.
        let live = entry.fetch_path == Some(FetchPath::Live);
        let resolved = entry.resolved_url.as_ref().filter(|_| live);
        let urls = entry.url.iter().chain(resolved);
        for url in urls.filter_map(|u| Url::parse(u).ok()) {
            let norm = normalize_url(&url);
            if self.done_owner(&entry.key, &norm).is_none() {
                self.url_owner.insert(norm, entry.key.clone());
            }
        }
        if let Some(hash) = &entry.content_hash {
            self.hash_owner
                .entry(hash.clone())
                .or_insert(entry.key.clone());
        }
    }

    /// Done, skipped and expired keys are final; failed and incomplete
    /// ones are retried.
    pub fn is_settled(&self, key: &ItemKey) -> bool {
        let final_status = matches!(
            self.settled.get(key),
            Some(Status::Done | Status::Skipped | Status::Expired)
        );
        final_status && !self.incomplete.contains(key)
    }

    /// Every key of `source` whose latest entry is done, with when it was
    /// recorded done: what retention ages (#1666).
    pub fn done_of(&self, source: SourceKind) -> Vec<(ItemKey, DateTime<Utc>)> {
        let mut done: Vec<(ItemKey, DateTime<Utc>)> = self
            .done_at
            .iter()
            .filter(|(key, _)| key.source() == source)
            .map(|(key, at)| (key.clone(), *at))
            .collect();
        done.sort();
        done
    }

    /// Whether any entry names `key`: enough for an item that can only
    /// ever be written incomplete (a metadata-only video), which is
    /// therefore written once.
    pub fn is_known(&self, key: &ItemKey) -> bool {
        self.settled.contains_key(key)
    }

    /// Up to `n` settled keys of `source`, the most recently written
    /// first: where an incremental walk of a newest-first feed can stop.
    pub fn recent_settled(&self, source: SourceKind, n: usize) -> Vec<ItemKey> {
        let mut seen = HashSet::new();
        self.order
            .iter()
            .rev()
            .filter(|key| key.source() == source && self.is_settled(key))
            .filter(|key| seen.insert(*key))
            .take(n)
            .cloned()
            .collect()
    }

    /// The key that already owns this URL (done earlier, or claimed this
    /// run), or `None` after claiming it for `key`.
    pub fn claim_url(&mut self, key: &ItemKey, url: &Url) -> Option<ItemKey> {
        let norm = normalize_url(url);
        match self.url_owner.get(&norm) {
            Some(owner) if owner != key => Some(owner.clone()),
            Some(_) => None,
            None => {
                self.url_owner.insert(norm, key.clone());
                None
            }
        }
    }

    /// The other key that owns this URL and is done. An in-flight claim
    /// does not count: its fetch may still fail.
    pub fn done_url_owner(&self, key: &ItemKey, url: &Url) -> Option<ItemKey> {
        self.done_owner(key, &normalize_url(url))
    }

    fn done_owner(&self, key: &ItemKey, norm: &str) -> Option<ItemKey> {
        self.url_owner
            .get(norm)
            .filter(|owner| *owner != key && self.settled.get(*owner) == Some(&Status::Done))
            .cloned()
    }

    /// The key whose note holds `key`'s content: `key` itself, or, when
    /// `key` was recorded a duplicate, the end of that chain (#1684). A
    /// URL claim stays with the key that claimed it, so a later save of
    /// that URL is resolved through here to the note that survived.
    pub fn survivor(&self, key: &ItemKey) -> ItemKey {
        let mut current = key;
        // Each step is a distinct entry, so a cycle (never written, but
        // the ledger is a file) stops after as many steps as there are.
        for _ in 0..=self.duplicate_of.len() {
            match self.duplicate_of.get(current) {
                Some(owner) => current = owner,
                None => break,
            }
        }
        current.clone()
    }

    /// The other done key with this body hash, if any.
    pub fn hash_owner(&self, key: &ItemKey, hash: &str) -> Option<ItemKey> {
        self.hash_owner
            .get(hash)
            .filter(|owner| *owner != key)
            .cloned()
    }

    /// Appends one line and syncs it to disk before returning.
    pub fn record(&mut self, entry: &Entry) -> io::Result<()> {
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("ledger opened read-only"))?;
        let mut line = serde_json::to_string(entry).map_err(io::Error::other)?;
        line.push('\n');
        file.write_all(line.as_bytes())?;
        file.sync_data()?;
        self.apply(entry);
        Ok(())
    }
}

/// Tracking parameters dropped when comparing or citing URLs, besides
/// every `utm_*`. `shem` is Google's share.google marker.
const TRACKING_PARAMS: &[&str] = &[
    "fbclid", "gclid", "dclid", "msclkid", "yclid", "igshid", "mc_cid", "mc_eid", "ref", "ref_src",
    "shem", "srsltid",
];

fn is_tracking_param(key: &str) -> bool {
    key.starts_with("utm_") || TRACKING_PARAMS.contains(&key)
}

/// `url` without tracking parameters, otherwise untouched: the link a
/// note cites and the ledger records.
pub fn clean_url(url: &Url) -> Url {
    if !url.query_pairs().any(|(k, _)| is_tracking_param(&k)) {
        return url.clone();
    }
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| !is_tracking_param(k))
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut clean = url.clone();
    if kept.is_empty() {
        clean.set_query(None);
    } else {
        clean.query_pairs_mut().clear().extend_pairs(kept);
    }
    clean
}

/// A comparison key for "the same page": scheme, `www.`, fragment,
/// tracking parameters and a trailing slash do not count.
pub fn normalize_url(url: &Url) -> String {
    let host = url.host_str().unwrap_or("");
    let host = host.strip_prefix("www.").unwrap_or(host);
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = url.path();
    let path = if path.len() > 1 {
        path.trim_end_matches('/')
    } else {
        ""
    };
    let query: Vec<String> = url
        .query_pairs()
        .filter(|(k, _)| !is_tracking_param(k))
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    let query = if query.is_empty() {
        String::new()
    } else {
        format!("?{}", query.join("&"))
    };
    format!("//{host}{port}{path}{query}")
}

/// An [`ItemKey`] is written as `"<source>/<id>"`; a bare number (a
/// line from before #1663) is read as a Raindrop id.
mod key_serde {
    use dbs_clip::ItemKey;
    use serde::{Deserialize, Deserializer, Serializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Raindrop(u64),
        Key(String),
    }

    impl Wire {
        fn key<E: serde::de::Error>(self) -> Result<ItemKey, E> {
            match self {
                Wire::Raindrop(id) => Ok(ItemKey::raindrop(id)),
                Wire::Key(text) => text.parse().map_err(E::custom),
            }
        }
    }

    pub fn serialize<S: Serializer>(key: &ItemKey, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(key)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<ItemKey, D::Error> {
        Wire::deserialize(d)?.key()
    }

    pub mod option {
        use super::Wire;
        use dbs_clip::ItemKey;
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(key: &Option<ItemKey>, s: S) -> Result<S::Ok, S::Error> {
            match key {
                Some(k) => super::serialize(k, s),
                None => s.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ItemKey>, D::Error> {
            Option::<Wire>::deserialize(d)?.map(Wire::key).transpose()
        }
    }
}

mod fetch_path_serde {
    use dbs_clip::FetchPath;
    use serde::{Deserialize, Deserializer, Serializer};

    const ALL: [FetchPath; 4] = [
        FetchPath::Live,
        FetchPath::RaindropCache,
        FetchPath::Wayback,
        FetchPath::XOembed,
    ];

    pub fn serialize<S: Serializer>(path: &Option<FetchPath>, s: S) -> Result<S::Ok, S::Error> {
        match path {
            Some(p) => s.serialize_str(p.as_str()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<FetchPath>, D::Error> {
        let Some(text) = Option::<String>::deserialize(d)? else {
            return Ok(None);
        };
        ALL.into_iter()
            .find(|p| p.as_str() == text)
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown fetch_path {text:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(s: &str) -> Url {
        Url::parse(s).expect("url")
    }

    fn k(id: u64) -> ItemKey {
        ItemKey::raindrop(id)
    }

    #[test]
    fn normalize_ignores_noise_but_keeps_meaningful_query() {
        let a = normalize_url(&url("https://www.Example.com/post/?utm_source=x&id=7#top"));
        let b = normalize_url(&url("http://example.com/post?id=7&fbclid=abc"));
        assert_eq!(a, b);
        assert_eq!(a, "//example.com/post?id=7");
        assert_ne!(a, normalize_url(&url("https://example.com/post?id=8")));
        assert_eq!(normalize_url(&url("https://example.com/")), "//example.com");
    }

    #[test]
    fn clean_url_drops_trackers_and_keeps_the_rest() {
        let shared = url("https://x.com/kanzo/status/19?shem=abc&s=20&utm_source=share#r");
        assert_eq!(
            clean_url(&shared).as_str(),
            "https://x.com/kanzo/status/19?s=20#r"
        );
        assert_eq!(
            clean_url(&url("https://e.com/a?shem=1")).as_str(),
            "https://e.com/a"
        );
        let plain = url("https://e.com/a?q=a+b&id=7");
        assert_eq!(clean_url(&plain), plain);
    }

    #[test]
    fn done_entry_owns_its_resolved_url() {
        let line = r#"{"id":1,"status":"done","url":"https://share.google/aa","resolved_url":"https://x.com/p/1","fetch_path":"live","at":"2026-11-24T08:00:00Z"}"#;
        let (mut ledger, report) = Ledger::replay(line);
        assert_eq!(report.entries, 1);
        assert_eq!(
            ledger.done_url_owner(&k(2), &url("https://x.com/p/1?shem=z")),
            Some(k(1))
        );
        assert_eq!(
            ledger.claim_url(&k(2), &url("https://share.google/aa")),
            Some(k(1))
        );
    }

    #[test]
    fn fallback_entry_does_not_own_the_rejected_live_destination() {
        let line = r#"{"id":1,"status":"done","url":"https://e.com/a","resolved_url":"https://e.com/login","fetch_path":"raindrop_cache","at":"2026-11-24T08:00:00Z"}"#;
        let (ledger, _) = Ledger::replay(line);
        assert_eq!(
            ledger.done_url_owner(&k(2), &url("https://e.com/login")),
            None
        );
    }

    #[test]
    fn a_duplicate_resolves_to_the_end_of_its_chain_and_a_cycle_stops() {
        let lines = [
            r#"{"id":1,"status":"done","at":"2026-11-24T08:00:00Z"}"#,
            r#"{"id":2,"status":"skipped","at":"2026-11-24T08:00:00Z","duplicate_of":1}"#,
            r#"{"id":3,"status":"skipped","at":"2026-11-24T08:00:00Z","duplicate_of":2}"#,
            r#"{"id":4,"status":"skipped","at":"2026-11-24T08:00:00Z","duplicate_of":5}"#,
            r#"{"id":5,"status":"skipped","at":"2026-11-24T08:00:00Z","duplicate_of":4}"#,
        ]
        .join("\n");
        let (ledger, _) = Ledger::replay(&lines);
        assert_eq!(ledger.survivor(&k(3)), k(1));
        assert_eq!(ledger.survivor(&k(1)), k(1));
        assert_eq!(ledger.survivor(&k(9)), k(9));
        let looped = ledger.survivor(&k(4));
        assert!(looped == k(4) || looped == k(5));
    }

    #[test]
    fn in_flight_claim_is_not_a_done_owner() {
        let (mut ledger, _) = Ledger::replay("");
        assert_eq!(ledger.claim_url(&k(1), &url("https://e.com/post")), None);
        assert_eq!(
            ledger.done_url_owner(&k(2), &url("https://e.com/post")),
            None
        );
    }

    #[test]
    fn old_line_without_resolved_url_still_loads() {
        let line = r#"{"id":3,"status":"failed","url":"https://e.com/a","at":"2026-11-24T08:00:00Z","reason":"x"}"#;
        let entry: Entry = serde_json::from_str(line).expect("old line");
        assert_eq!(entry.resolved_url, None);
        assert!(!serde_json::to_string(&entry)
            .expect("json")
            .contains("resolved_url"));
    }

    #[test]
    fn entry_round_trips_and_omits_empty_fields() {
        let entry = Entry {
            key: k(1),
            status: Status::Done,
            url: Some("https://e.com/a".into()),
            resolved_url: None,
            fetch_path: Some(FetchPath::RaindropCache),
            content_hash: Some("ab".into()),
            at: DateTime::parse_from_rfc3339("2026-11-24T08:00:00Z")
                .expect("time")
                .to_utc(),
            reason: None,
            duplicate_of: None,
            incomplete: false,
        };
        let line = serde_json::to_string(&entry).expect("json");
        assert_eq!(
            line,
            r#"{"key":"raindrop/1","status":"done","url":"https://e.com/a","fetch_path":"raindrop_cache","content_hash":"ab","at":"2026-11-24T08:00:00Z"}"#
        );
        assert_eq!(serde_json::from_str::<Entry>(&line).expect("parse"), entry);
        assert!(serde_json::from_str::<Entry>(&line.replace("raindrop_cache", "ftp")).is_err());
    }

    #[test]
    fn lines_from_before_item_keys_load_as_raindrop_keys() {
        let old = r#"{"id":1914904474,"status":"skipped","url":"https://e.com/a","at":"2026-11-24T08:00:00Z","reason":"duplicate: same URL","duplicate_of":1900852003}"#;
        let entry: Entry = serde_json::from_str(old).expect("old line");
        assert_eq!(entry.key, ItemKey::raindrop(1914904474));
        assert_eq!(entry.duplicate_of, Some(ItemKey::raindrop(1900852003)));

        let (ledger, report) = Ledger::replay(&format!("{old}\n"));
        assert_eq!(report.entries, 1);
        assert!(ledger.is_settled(&"raindrop/1914904474".parse().expect("key")));
    }

    #[test]
    fn keys_from_other_sources_round_trip_and_bad_keys_are_unreadable() {
        let line = r#"{"key":"reddit/t3_abc","status":"done","content_hash":"ab","at":"2026-11-24T08:00:00Z","duplicate_of":"youtube/dQw4w9WgXcQ"}"#;
        let entry: Entry = serde_json::from_str(line).expect("line");
        assert_eq!(entry.key.to_string(), "reddit/t3_abc");
        assert_eq!(entry.url, None);
        assert_eq!(serde_json::to_string(&entry).expect("json"), line);
        for bad in [r#""reddit/../x""#, r#""pocket/1""#, "-1"] {
            let line = format!(r#"{{"key":{bad},"status":"done","at":"2026-11-24T08:00:00Z"}}"#);
            assert!(serde_json::from_str::<Entry>(&line).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_incomplete_skip_is_known_but_not_settled_until_done() {
        let video: ItemKey = "youtube/dQw4w9WgXcQ".parse().expect("key");
        let skipped = r#"{"key":"youtube/dQw4w9WgXcQ","status":"skipped","content_hash":"a","at":"2026-12-02T08:00:00Z","reason":"no_captions","incomplete":true}"#;
        let (ledger, _) = Ledger::replay(skipped);
        assert!(ledger.is_known(&video));
        assert!(!ledger.is_settled(&video));
        assert_eq!(ledger.hash_owner(&k(1), "a"), None);
        let done = r#"{"key":"youtube/dQw4w9WgXcQ","status":"done","content_hash":"b","at":"2026-12-02T09:00:00Z"}"#;
        let (ledger, _) = Ledger::replay(&format!("{skipped}\n{done}"));
        assert!(ledger.is_settled(&video));
        assert!(!Ledger::replay("").0.is_known(&video));
    }

    #[test]
    fn recent_settled_is_newest_first_per_source_and_skips_failed_keys() {
        let line = |key: &str, status: &str| {
            format!(r#"{{"key":"{key}","status":"{status}","at":"2026-12-02T08:00:00Z"}}"#)
        };
        let text = [
            line("reddit/t3_a", "done"),
            line("raindrop/1", "done"),
            line("reddit/t3_b", "skipped"),
            line("reddit/t1_c", "failed"),
            line("reddit/t3_a", "done"),
            line("reddit/t3_d", "done"),
        ]
        .join("\n");
        let (ledger, _) = Ledger::replay(&text);
        let ids = |n| -> Vec<String> {
            ledger
                .recent_settled(SourceKind::Reddit, n)
                .iter()
                .map(|k| k.id().to_string())
                .collect()
        };
        assert_eq!(ids(10), ["t3_d", "t3_a", "t3_b"]);
        assert_eq!(ids(2), ["t3_d", "t3_a"]);
    }

    #[test]
    fn an_expired_key_stays_settled_and_gives_up_its_url_and_hash() {
        let key: ItemKey = "reddit/t3_a-top".parse().expect("key");
        let other: ItemKey = "reddit/t3_a".parse().expect("key");
        let done = r#"{"key":"reddit/t3_a-top","status":"done","url":"https://e.com/a","content_hash":"h","at":"2026-09-01T08:00:00Z"}"#;
        let (ledger, _) = Ledger::replay(done);
        assert_eq!(ledger.hash_owner(&other, "h"), Some(key.clone()));
        assert_eq!(
            ledger.done_url_owner(&other, &url("https://e.com/a")),
            Some(key.clone())
        );
        let at = DateTime::parse_from_rfc3339("2026-09-01T08:00:00Z").expect("time");
        assert_eq!(
            ledger.done_of(SourceKind::Reddit),
            [(key.clone(), at.to_utc())]
        );
        assert!(ledger.done_of(SourceKind::Raindrop).is_empty());

        let expired = r#"{"key":"reddit/t3_a-top","status":"expired","at":"2026-12-01T08:00:00Z","reason":"expired"}"#;
        let (ledger, report) = Ledger::replay(&format!("{done}\n{expired}"));
        assert_eq!(report.unreadable, 0);
        assert!(ledger.is_settled(&key));
        assert_eq!(ledger.hash_owner(&other, "h"), None);
        assert_eq!(ledger.done_url_owner(&other, &url("https://e.com/a")), None);
        assert!(ledger.done_of(SourceKind::Reddit).is_empty());
    }

    #[test]
    fn open_creates_the_ledger_folder() {
        let root = std::env::temp_dir().join(format!("dbs-pipeline-ledger-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let path = root.join("raindrop/ledger.jsonl");
        let (_, report) = Ledger::open(&path).expect("open in a missing folder");
        assert_eq!(report, LoadReport::default());
        assert!(path.exists());
        std::fs::remove_dir_all(&root).expect("cleanup");
    }
}
