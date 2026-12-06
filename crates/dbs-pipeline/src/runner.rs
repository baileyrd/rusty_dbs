//! The batch runner: fetch, clip and write each item (or write an
//! already rendered document as is), recording every outcome in the
//! ledger.
//!
//! Workers share one ledger (behind a mutex, held only to claim or record,
//! never during a fetch) and one Raindrop client (one rate limiter). A
//! cancelled run stops taking items; items in flight finish and record,
//! so the ledger stays consistent.

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{NaiveDate, Utc};
use dbs_clip::{annotate, clip, x, ClipError, Clipped, FetchPath, SourceMeta};
use dbs_core::{CancelToken, ManagedHttpClient};
use url::Url;

use crate::fetch::{x_status, Content, CopyStore, Fetched, Fetcher};
use crate::ledger::{clean_url, Entry, Ledger, Status};
use crate::similar::{Sketch, SketchIndex};
use crate::source::{Body, Item, ItemKey, Link};

/// Settings for one batch.
#[derive(Debug, Clone)]
pub struct Batch {
    /// The raw root: notes are written as `<out_dir>/<source>/<id>.md`.
    pub out_dir: PathBuf,
    /// The `clipped:` date for every note in the batch.
    pub clipped: NaiveDate,
    /// Items fetched at once (at least one).
    pub concurrency: usize,
    /// Where Wayback lives: `https://archive.org/` outside tests.
    pub wayback_base: Url,
    /// Where X's oEmbed lives: `https://publish.x.com/` outside tests.
    pub x_oembed_base: Url,
}

/// Counts for one run.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Summary {
    pub done: usize,
    pub failed: usize,
    pub skipped: usize,
    /// Settled by an earlier run, so not touched.
    pub already_settled: usize,
    /// Not started because the run was cancelled, or a same-URL duplicate
    /// whose owner had no note even after the batch (left for a later run).
    pub not_started: usize,
}

enum Outcome {
    Recorded(Status),
    AlreadySettled,
    /// A duplicate of a page still being fetched: tried again after the
    /// batch, when its owner has settled (#1684).
    Deferred,
}

/// What a fetch path's content became.
enum Page {
    /// Recorded as such, not clipped.
    Pdf,
    Clipped(Clipped),
}

/// Runs the batch. `pages` makes one page client per worker.
///
/// # Errors
/// A ledger or note write failure stops the run: without the ledger the
/// batch could not resume safely.
pub fn run<C>(
    items: Vec<Item>,
    ledger: &Mutex<Ledger>,
    copies: &C,
    pages: &(dyn Fn() -> Result<ManagedHttpClient, String> + Sync),
    batch: &Batch,
    cancel: &CancelToken,
) -> io::Result<Summary>
where
    C: CopyStore + Sync + ?Sized,
{
    fs::create_dir_all(&batch.out_dir)?;
    let sketches = Mutex::new(SketchIndex::load(&batch.out_dir)?);
    let shared = Shared {
        ledger,
        sketches: &sketches,
    };
    let queue = Mutex::new(VecDeque::from(items));
    let deferred = Mutex::new(VecDeque::new());
    let summary = Mutex::new(Summary::default());
    let workers = batch.concurrency.max(1);
    let pool = Pool {
        queue: &queue,
        deferred: Some(&deferred),
        summary: &summary,
    };
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| scope.spawn(|| worker(pool, shared, copies, pages, batch, cancel)))
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(io::Error::other("worker panicked")))
            })
            .collect::<io::Result<Vec<()>>>()
    })?;
    lock(&summary)?.not_started += lock(&queue)?.len();
    // Every owner has settled now: one worker settles the deferred
    // duplicates in order, and any still deferred wait for the next run.
    let last = Pool {
        queue: &deferred,
        deferred: None,
        summary: &summary,
    };
    worker(last, shared, copies, pages, batch, cancel)?;
    lock(&summary)?.not_started += lock(&deferred)?.len();
    let summary = lock(&summary)?.to_owned();
    Ok(summary)
}

/// Where a worker takes items from and reports to.
#[derive(Clone, Copy)]
struct Pool<'a> {
    queue: &'a Mutex<VecDeque<Item>>,
    /// Where deferred items go; `None` in the last pass, which counts them
    /// as not started.
    deferred: Option<&'a Mutex<VecDeque<Item>>>,
    summary: &'a Mutex<Summary>,
}

/// What every worker settles against. Lock order: ledger, then sketches.
#[derive(Clone, Copy)]
struct Shared<'a> {
    ledger: &'a Mutex<Ledger>,
    /// Sketches of the notes written so far (#1661).
    sketches: &'a Mutex<SketchIndex>,
}

fn worker<C: CopyStore + Sync + ?Sized>(
    pool: Pool<'_>,
    shared: Shared<'_>,
    copies: &C,
    pages: &(dyn Fn() -> Result<ManagedHttpClient, String> + Sync),
    batch: &Batch,
    cancel: &CancelToken,
) -> io::Result<()> {
    if lock(pool.queue)?.is_empty() {
        return Ok(());
    }
    let client = pages().map_err(io::Error::other)?;
    let mut fetcher = Fetcher::new(
        client,
        copies,
        batch.wayback_base.clone(),
        batch.x_oembed_base.clone(),
    );
    loop {
        if cancel.cancelled() {
            return Ok(());
        }
        let Some(item) = lock(pool.queue)?.pop_front() else {
            return Ok(());
        };
        let outcome = process(&item, &mut fetcher, shared, batch)?;
        match (outcome, pool.deferred) {
            (Outcome::Deferred, Some(later)) => lock(later)?.push_back(item),
            (Outcome::Deferred, None) => lock(pool.summary)?.not_started += 1,
            (outcome, _) => count(&mut *lock(pool.summary)?, outcome),
        }
    }
}

fn count(summary: &mut Summary, outcome: Outcome) {
    match outcome {
        Outcome::AlreadySettled => summary.already_settled += 1,
        Outcome::Recorded(Status::Done) => summary.done += 1,
        Outcome::Recorded(Status::Failed) => summary.failed += 1,
        // The runner never expires an item; retention does (#1666).
        Outcome::Recorded(Status::Skipped | Status::Expired) => summary.skipped += 1,
        Outcome::Deferred => summary.not_started += 1,
    }
}

fn process<C: CopyStore + ?Sized>(
    item: &Item,
    fetcher: &mut Fetcher<'_, C>,
    shared: Shared<'_>,
    batch: &Batch,
) -> io::Result<Outcome> {
    if lock(shared.ledger)?.is_settled(&item.key) {
        return Ok(Outcome::AlreadySettled);
    }
    match &item.body {
        Body::Link(link) => process_link(item, link, fetcher, shared, batch),
        Body::Document(doc) => {
            let base = entry(item, Status::Skipped);
            settle_clipped(item, doc, base, &mut *lock(shared.ledger)?, shared, batch)
        }
        Body::Incomplete { document, reason } => {
            write_note(&batch.out_dir, &item.key, &document.markdown())?;
            let skipped = Entry {
                incomplete: true,
                ..entry(item, Status::Skipped)
            };
            let skipped = skipped
                .reason(reason.clone())
                .hash(document.content_hash.clone());
            record(&mut *lock(shared.ledger)?, skipped)
        }
    }
}

fn process_link<C: CopyStore + ?Sized>(
    item: &Item,
    link: &Link,
    fetcher: &mut Fetcher<'_, C>,
    shared: Shared<'_>,
    batch: &Batch,
) -> io::Result<Outcome> {
    let ledger = shared.ledger;
    {
        let mut ledger = lock(ledger)?;
        if let Some(owner) = ledger.claim_url(&item.key, &link.url) {
            let base = entry(item, Status::Skipped);
            return duplicate(item, base, owner, "same URL", &mut ledger, batch);
        }
    }
    let fetched = fetcher.fetch(&item.key, &link.url, |path, resolved, content| {
        prepare(item, link, path, resolved, content, batch.clipped)
    });
    match fetched {
        Ok(fetched) => settle(item, fetched, shared, batch),
        Err(failure) => {
            let entry = entry(item, Status::Failed)
                .resolved(failure.resolved.as_ref())
                .reason(failure.to_string());
            record(&mut *lock(ledger)?, entry)
        }
    }
}

/// Clips one path's content. A page with no article is refused, so the
/// fetch chain tries the next path.
fn prepare(
    item: &Item,
    link: &Link,
    path: FetchPath,
    resolved: Option<&Url>,
    content: Content,
    clipped: NaiveDate,
) -> Result<Page, String> {
    let meta = source_meta(item, link, resolved, path, clipped);
    let clipped = match content {
        Content::Pdf => return Ok(Page::Pdf),
        Content::Html(html) => clip(&html, &meta),
        Content::Text(text) => clip(&text_to_html(&text), &meta),
        Content::XPost(post) => x::render(&post, &meta),
    };
    match clipped {
        Ok(c) => Ok(Page::Clipped(c)),
        Err(ClipError::NoContent) => Err("page had no article content".to_string()),
    }
}

fn settle(
    item: &Item,
    fetched: Fetched<Page>,
    shared: Shared<'_>,
    batch: &Batch,
) -> io::Result<Outcome> {
    let ledger = shared.ledger;
    let resolved = fetched.resolved.as_ref();
    let base = entry(item, Status::Skipped)
        .path(fetched.path)
        .resolved(resolved);
    let clipped = match fetched.content {
        Page::Pdf => return record(&mut *lock(ledger)?, base.reason("pdf".to_string())),
        Page::Clipped(c) => c,
    };
    let mut ledger = lock(ledger)?;
    let landed = resolved.filter(|_| fetched.path == FetchPath::Live);
    if let Some(owner) = landed.and_then(|url| ledger.done_url_owner(&item.key, url)) {
        return duplicate(item, base, owner, "same resolved URL", &mut ledger, batch);
    }
    settle_clipped(item, &clipped, base, &mut ledger, shared, batch)
}

/// Writes a clipped page or a rendered document unless another done
/// item already has its content, or, for a fetched page, a note of the
/// same source is a near copy of it (#1661, D204); `base` is the entry to
/// complete. The caller holds the ledger lock.
///
/// A rendered document is never a near copy: it is keyed by its source's
/// own id, not a URL, and documents of one thread overlap by design (a
/// saved Reddit comment repeats its saved post's text, #1664).
fn settle_clipped(
    item: &Item,
    clipped: &Clipped,
    base: Entry,
    ledger: &mut Ledger,
    shared: Shared<'_>,
    batch: &Batch,
) -> io::Result<Outcome> {
    let hash = clipped.content_hash.clone();
    if let Some(owner) = ledger.hash_owner(&item.key, &hash) {
        return duplicate(item, base.hash(hash), owner, "same content", ledger, batch);
    }
    let sketch = match item.body {
        Body::Link(_) => Sketch::of(&clipped.body),
        Body::Document(_) | Body::Incomplete { .. } => None,
    };
    let mut sketches = lock(shared.sketches)?;
    if let Some(copy) = sketch
        .as_ref()
        .and_then(|s| sketches.near_copy(&item.key, s))
    {
        let why = format!("similar content (J={:.2})", copy.similarity);
        return duplicate(item, base.hash(hash), copy.key, &why, ledger, batch);
    }
    write_note(&batch.out_dir, &item.key, &clipped.markdown())?;
    sketches.set(&item.key, sketch);
    let done = Entry {
        status: Status::Done,
        ..base
    }
    .hash(hash);
    record(ledger, done)
}

/// The note's `source:` is where the live link landed when that page was
/// clipped (share.google resolves to the real post), else the saved link: a
/// fallback after a login or consent redirect must not cite the redirect.
/// An X post from oEmbed cites the post it was asked for (where the link
/// landed, else the saved link, trimmed to the post). Tracking parameters are removed either way.
fn source_meta(
    item: &Item,
    link: &Link,
    resolved: Option<&Url>,
    path: FetchPath,
    clipped: NaiveDate,
) -> SourceMeta {
    let post = (path == FetchPath::XOembed)
        .then(|| x_status(&link.url, resolved))
        .flatten();
    let source = match (path, resolved) {
        (FetchPath::Live, Some(url)) => clean_url(url),
        _ => post.unwrap_or_else(|| clean_url(&link.url)),
    };
    SourceMeta {
        source,
        clipped,
        fetch_path: path,
        key: Some(item.key.clone()),
        saved: item.saved,
        title: Some(link.title.clone()).filter(|t| !t.is_empty()),
        tags: item.tags.clone(),
        highlights: item.highlights.clone(),
    }
}

/// Records `item` as a duplicate of `owner`, after adding the item's
/// tags and highlights to the note that holds the owner's content (#1684):
/// the owner's own, or the one it was in turn a duplicate of. Merging
/// first means a crash in between only repeats a merge, which changes
/// nothing the second time. The caller holds the ledger lock, so no other
/// worker writes that note meanwhile.
///
/// An owner with no note that has not settled is a same-URL claim still
/// being fetched, for the first time or as the retry of an earlier
/// failure: the item is [`Outcome::Deferred`], not recorded, so its
/// annotations are not lost. An owner settled without a note (a PDF, an
/// expired note) has nowhere to take them.
fn duplicate(
    item: &Item,
    base: Entry,
    owner: ItemKey,
    why: &str,
    ledger: &mut Ledger,
    batch: &Batch,
) -> io::Result<Outcome> {
    let survivor = ledger.survivor(&owner);
    let path = note_path(&batch.out_dir, &survivor);
    let markdown = match fs::read_to_string(&path) {
        Ok(markdown) => Some(markdown),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    match markdown {
        Some(markdown) => annotate_note(&batch.out_dir, &survivor, &markdown, item)?,
        None if !ledger.is_settled(&survivor) => return Ok(Outcome::Deferred),
        None => {}
    }
    record(ledger, base.duplicate(owner, why))
}

fn annotate_note(root: &Path, key: &ItemKey, markdown: &str, item: &Item) -> io::Result<()> {
    match annotate(markdown, &item.tags, &item.highlights) {
        Some(annotated) => write_note(root, key, &annotated),
        None => Ok(()),
    }
}

fn record(ledger: &mut Ledger, entry: Entry) -> io::Result<Outcome> {
    let status = entry.status;
    ledger.record(&entry)?;
    Ok(Outcome::Recorded(status))
}

fn entry(item: &Item, status: Status) -> Entry {
    Entry {
        key: item.key.clone(),
        status,
        url: item.link().map(|l| l.url.to_string()),
        resolved_url: None,
        fetch_path: None,
        content_hash: None,
        at: Utc::now(),
        reason: None,
        duplicate_of: None,
        incomplete: false,
    }
}

impl Entry {
    fn reason(self, reason: String) -> Self {
        Entry {
            reason: Some(reason),
            ..self
        }
    }

    fn resolved(self, url: Option<&Url>) -> Self {
        Entry {
            resolved_url: url.map(|u| clean_url(u).to_string()),
            ..self
        }
    }

    fn path(self, path: FetchPath) -> Self {
        Entry {
            fetch_path: Some(path),
            ..self
        }
    }

    fn hash(self, hash: String) -> Self {
        Entry {
            content_hash: Some(hash),
            ..self
        }
    }

    fn duplicate(self, owner: ItemKey, why: &str) -> Self {
        Entry {
            duplicate_of: Some(owner),
            reason: Some(format!("duplicate: {why}")),
            ..self
        }
    }
}

/// Writes `<root>/<source>/<id>.md` through a temporary file and a
/// rename, so a crash never leaves a half-written note. The key's id is
/// a safe file name by construction.
pub fn write_note(root: &Path, key: &ItemKey, markdown: &str) -> io::Result<()> {
    let path = note_path(root, key);
    fs::create_dir_all(root.join(key.source().as_str()))?;
    let tmp = path.with_extension("md.tmp");
    fs::write(&tmp, markdown)?;
    fs::rename(&tmp, path)
}

/// `<root>/<source>/<id>.md`.
fn note_path(root: &Path, key: &ItemKey) -> PathBuf {
    root.join(key.source().as_str())
        .join(format!("{}.md", key.id()))
}

/// Raindrop's stored copy can be flat text: blank lines become
/// paragraphs and line breaks stay, so the clip core can read it.
pub fn text_to_html(text: &str) -> String {
    let escaped = text
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let paragraphs: Vec<String> = escaped
        .split("\n\n")
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(|p| format!("<p>{}</p>", p.replace('\n', "<br>")))
        .collect();
    format!(
        "<html><body><article>{}</article></body></html>",
        paragraphs.join("\n")
    )
}

fn lock<T>(m: &Mutex<T>) -> io::Result<std::sync::MutexGuard<'_, T>> {
    m.lock()
        .map_err(|_| io::Error::other("a worker panicked while holding a lock"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_to_html_escapes_and_splits_paragraphs() {
        assert_eq!(
            text_to_html("a < b & c\nnext\n\n\nsecond"),
            "<html><body><article><p>a &lt; b &amp; c<br>next</p>\n<p>second</p></article></body></html>"
        );
    }

    #[test]
    fn write_note_replaces_atomically_under_the_source_folder() {
        let dir = std::env::temp_dir().join(format!("dbs-pipeline-note-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("dir");
        write_note(&dir, &ItemKey::raindrop(7), "one").expect("write");
        write_note(&dir, &ItemKey::raindrop(7), "two").expect("rewrite");
        let reddit = "reddit/t3_abc".parse().expect("key");
        write_note(&dir, &reddit, "three").expect("write reddit");
        assert_eq!(
            fs::read_to_string(dir.join("raindrop/7.md")).expect("read"),
            "two"
        );
        assert!(!dir.join("raindrop/7.md.tmp").exists());
        assert_eq!(
            fs::read_to_string(dir.join("reddit/t3_abc.md")).expect("read"),
            "three"
        );
        fs::remove_dir_all(&dir).expect("cleanup");
    }
}
