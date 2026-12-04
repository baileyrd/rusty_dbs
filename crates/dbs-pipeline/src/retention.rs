//! Retention of followed-subreddit threads (Mill Board #1666; Nano
//! approved the automatic deletion on 2026-12-01, raw folder only).
//!
//! A followed thread's note (`reddit/<fullname>-top.md`) is deleted
//! [`RAW_TTL_DAYS`] days after it was written unless it was promoted:
//!
//! * **saved**: the post was saved later, so the ledger has its own key
//!   settled (whether its note was written or it was a duplicate of the
//!   followed one);
//! * **cited**: the key is in the cited list the caller passes (keys a
//!   distilled memory cites, exported from remind-me).
//!
//! Only followed keys are ever considered, only files in the raw folder
//! are deleted, and each deletion is recorded as an `expired` ledger line.
//! [`plan`] lists everything first, so a dry run shows the deletions.

use std::collections::HashSet;
use std::fmt;
use std::io;
use std::path::Path;

use chrono::{DateTime, Duration, Utc};

use crate::ledger::{Entry, Ledger, Status};
use crate::reddit_followed::followed_post;
use crate::source::{ItemKey, SourceKind};

/// Days a followed thread's raw note is kept unless promoted.
pub const RAW_TTL_DAYS: i64 = 90;

/// Why an old followed thread is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Promotion {
    /// The post was saved later.
    Saved,
    /// A distilled memory cites it.
    Cited,
}

/// What retention does with one followed thread past its time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    pub key: ItemKey,
    /// When its note was written (its ledger `done` line).
    pub written: DateTime<Utc>,
    /// `None`: expire it.
    pub kept: Option<Promotion>,
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let action = match self.kept {
            None => "expire",
            Some(Promotion::Saved) => "keep (saved later)",
            Some(Promotion::Cited) => "keep (cited by a distilled memory)",
        };
        write!(
            f,
            "{}\t{action}\twritten {}",
            self.key,
            self.written.date_naive()
        )
    }
}

/// Counts for one expiry run.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Expired {
    pub deleted: usize,
    /// Expired whose note was already gone.
    pub already_gone: usize,
}

/// Every followed thread written more than [`RAW_TTL_DAYS`] days before
/// `now`, oldest first, with whether it expires or is kept.
pub fn plan(ledger: &Ledger, cited: &HashSet<ItemKey>, now: DateTime<Utc>) -> Vec<Verdict> {
    let cutoff = now - Duration::days(RAW_TTL_DAYS);
    let mut verdicts: Vec<Verdict> = ledger
        .done_of(SourceKind::Reddit)
        .into_iter()
        .filter(|(_, written)| *written < cutoff)
        .filter_map(|(key, written)| {
            let post = followed_post(&key)?;
            let kept = promotion(ledger, cited, &key, post);
            Some(Verdict { key, written, kept })
        })
        .collect();
    verdicts.sort_by_key(|v| v.written);
    verdicts
}

fn promotion(
    ledger: &Ledger,
    cited: &HashSet<ItemKey>,
    key: &ItemKey,
    post: &str,
) -> Option<Promotion> {
    let saved = ItemKey::new(SourceKind::Reddit, post).ok()?;
    if ledger.is_settled(&saved) {
        return Some(Promotion::Saved);
    }
    if cited.contains(key) || cited.contains(&saved) {
        return Some(Promotion::Cited);
    }
    None
}

/// Deletes the note of each verdict that expires, from `<raw_root>/reddit/`,
/// and records an `expired` line for it. A note already gone is still
/// recorded.
///
/// # Errors
/// A deletion other than "not found", or a ledger write, stops the run;
/// what was recorded before it stays recorded.
pub fn expire(ledger: &mut Ledger, raw_root: &Path, verdicts: &[Verdict]) -> io::Result<Expired> {
    let mut expired = Expired::default();
    for verdict in verdicts.iter().filter(|v| v.kept.is_none()) {
        if followed_post(&verdict.key).is_none() {
            return Err(io::Error::other(format!(
                "{} is not a followed thread",
                verdict.key
            )));
        }
        let note = raw_root
            .join(verdict.key.source().as_str())
            .join(format!("{}.md", verdict.key.id()));
        let gone = match std::fs::remove_file(&note) {
            Ok(()) => false,
            Err(e) if e.kind() == io::ErrorKind::NotFound => true,
            Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", note.display()))),
        };
        let reason = format!(
            "followed-subreddit thread past {RAW_TTL_DAYS} days{}",
            if gone { "; note was already gone" } else { "" }
        );
        ledger.record(&expired_entry(&verdict.key, reason))?;
        if gone {
            expired.already_gone += 1;
        } else {
            expired.deleted += 1;
        }
    }
    Ok(expired)
}

fn expired_entry(key: &ItemKey, reason: String) -> Entry {
    Entry {
        key: key.clone(),
        status: Status::Expired,
        url: None,
        resolved_url: None,
        fetch_path: None,
        content_hash: None,
        at: Utc::now(),
        reason: Some(reason),
        duplicate_of: None,
        incomplete: false,
    }
}

/// Reads a cited list: one key a line (`reddit/t3_abc-top` or
/// `reddit/t3_abc`), blank lines and `#` comments ignored.
///
/// # Errors
/// A line that is not a key, with its line number.
pub fn parse_cited(text: &str) -> Result<HashSet<ItemKey>, String> {
    text.lines()
        .enumerate()
        .map(|(n, line)| (n + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'))
        .map(|(n, line)| {
            line.parse::<ItemKey>()
                .map_err(|e| format!("cited list line {n}: {e}"))
        })
        .collect()
}
