//! `dbs-pipeline`: run (or dry-run) one knowledge-pipeline batch.
//!
//! ```text
//! dbs-pipeline --out DIR (--ids 1,2,3 | --newest N) [--source raindrop|reddit|youtube]
//!              [--dry-run] [--ledger PATH] [--concurrency 4]
//! dbs-pipeline --out DIR --source reddit (--export DIR | --followed
//!              | --expire-followed [--cited FILE]) [--dry-run]
//!              [--token-env RAINDROP_TOKEN] [--session-env REDDIT_SESSION_DIR] [--headed]
//!              [--cookies FILE | --cookies-from-browser NAME] [--allowlist FILE] [--yt-dlp BIN]
//! ```
//!
//! `--out` is the raw root (such as `~/knowledge/raw`): notes go to
//! `<out>/<source>/<id>.md`. The ledger defaults to
//! `<out>/raindrop/ledger.jsonl`, where batch 1 left it, for every
//! source: one ledger is what dedupes a Reddit link post's target
//! against the same page saved in Raindrop. An `--out` that already
//! names a source folder is refused, so notes never land in
//! `raindrop/raindrop/`.
//!
//! `--source reddit --newest N` ingests up to N saves the ledger has not
//! settled, oldest first, through the logged-in browser
//! session the Reddit backup connector captured (`REDDIT_SESSION_DIR`).
//! Run it daily: Reddit lists only the newest ~1,000 saves.
//!
//! `--source reddit --export DIR` (#1665) imports the saves listed in an
//! unzipped Reddit data export (`saved_posts.csv`, `saved_comments.csv`)
//! that the ledger has not settled, fetched again by id 100 at a time and
//! written after each hundred, so a stopped import resumes. With
//! `--dry-run` it reads the export, counts what is left to import, and
//! walks the whole saved feed once to measure Reddit's listing cap.
//!
//! `--source reddit --followed` (#1666) ingests each subscribed
//! subreddit's top 5 posts of the week as `reddit/<fullname>-top.md`; run
//! it weekly. `--expire-followed` deletes those notes 90 days after they
//! were written unless the post was saved later or its key is in
//! `--cited FILE` (one key a line), recording each in the ledger; with
//! `--dry-run` it only lists them.
//!
//! `--source youtube` (#1667) needs the account's cookies; `--newest N`
//! reads the N newest of Liked and of Watch Later, `--ids` takes video
//! ids. `--allowlist FILE` (one channel id a line) also reads subscribed
//! channels' uploads (#1668): allowlisted channels get transcripts, the
//! rest metadata-only notes.
//!
//! A Raindrop bookmark of a YouTube video (#1677) goes through yt-dlp
//! like a liked video instead of the page clipper; `--cookies` is
//! optional there (public videos need none), and `--yt-dlp` names the
//! binary for every source.
//!
//! The Raindrop token and the session path are read from the
//! environment and never printed.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::NaiveDate;
use dbs_clip::youtube::VideoId;
use dbs_connector_reddit::{acquire, Progress, Request, Walk};
use dbs_connector_youtube::{YouTubeConfig, YouTubeConnector};
use dbs_core::CancelToken;
use dbs_pipeline::fetch::{page_http_client, CopyStore, NoCopies};
use dbs_pipeline::ledger::Ledger;
use dbs_pipeline::plan::plan;
use dbs_pipeline::reddit::{self, RedditSaved, IDS_PER_CALL};
use dbs_pipeline::reddit_export::{self, CapReport};
use dbs_pipeline::reddit_followed;
use dbs_pipeline::retention;
use dbs_pipeline::runner::{run, Batch, Summary};
use dbs_pipeline::source::{api_http_client, ItemKey, Listing, RaindropApi, Source, SourceKind};
use dbs_pipeline::youtube::{Allowlist, Cookies, Subscriptions, VideoLinks, YouTubeSource, YtDlp};
use url::Url;

const RAINDROP_BASE: &str = "https://api.raindrop.io/";
const WAYBACK_BASE: &str = "https://archive.org/";
/// X's oEmbed host; publish.twitter.com redirects here.
const X_OEMBED_BASE: &str = "https://publish.x.com/";
const YOUTUBE_BASE: &str = "https://www.youtube.com/";
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// One yt-dlp call: a list's flat extraction, or one video.
const YT_DLP_TIMEOUT: Duration = Duration::from_secs(600);
/// Upload feeds fetched a minute.
const FEEDS_PER_MIN: u32 = 60;
/// Pages of the saved feed walked at most (the backup's default).
const REDDIT_MAX_PAGES: u32 = 100;
/// Seconds between Reddit requests. The backup's 2 s held for its
/// thread-free walk, but the first live `--followed` runs (#1666, about
/// 350 requests, most of them threads) hit a 429 that outlasted every
/// retry; 5 s keeps a run near 12 requests a minute.
const REDDIT_DELAY_SECS: f64 = 5.0;
/// Where every source's ledger lives by default (see the module docs).
const LEDGER_FOLDER: SourceKind = SourceKind::Raindrop;

#[derive(Debug, PartialEq, Eq)]
enum Selection {
    Ids(Vec<String>),
    Newest(usize),
    /// Reddit only: the saves of an unzipped data export (#1665).
    Export(PathBuf),
    /// Reddit only: this week's top posts of the followed subreddits (#1666).
    Followed,
    /// Reddit only: expire old followed threads, keeping the cited ones.
    ExpireFollowed {
        cited: Option<PathBuf>,
    },
}

#[derive(Debug)]
struct Args {
    source: SourceKind,
    out: PathBuf,
    ledger: PathBuf,
    selection: Selection,
    dry_run: bool,
    concurrency: usize,
    token_env: String,
    session_env: String,
    headed: bool,
    /// Required for `--source youtube`, optional for Raindrop's videos.
    cookies: Option<Cookies>,
    /// Only `--source youtube` reads it.
    allowlist: Option<PathBuf>,
    yt_dlp: String,
}

const USAGE: &str = "usage: dbs-pipeline --out RAW_ROOT (--ids 1,2,3 | --newest N) \
[--source raindrop|reddit|youtube] [--dry-run] [--ledger PATH] [--concurrency N] \
[--token-env NAME] [--session-env NAME] [--headed] \
[--cookies FILE | --cookies-from-browser NAME] [--allowlist FILE] [--yt-dlp BIN]\n\
       dbs-pipeline --out RAW_ROOT --source reddit (--export DIR | --followed \
| --expire-followed [--cited FILE]) [--dry-run] [--ledger PATH]";

fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match execute(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn execute(args: &Args) -> Result<(), String> {
    match args.source {
        SourceKind::Raindrop => execute_raindrop(args),
        SourceKind::Reddit => execute_reddit(args),
        SourceKind::YouTube => execute_youtube(args),
    }
}

fn execute_raindrop(args: &Args) -> Result<(), String> {
    let token = env_value(&args.token_env, "a Raindrop API token")?;
    let base = Url::parse(RAINDROP_BASE).map_err(|e| e.to_string())?;
    let mut api = RaindropApi::new(
        api_http_client(HTTP_TIMEOUT).map_err(|e| e.to_string())?,
        base,
        token,
    );
    if args.dry_run {
        // Planning lists bookmarks only: routing videos would run yt-dlp.
        let listing = select(&mut api, &args.selection)?;
        return dry_run(args, &listing);
    }
    let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let listing = {
        let pages = std::cell::RefCell::new(page_http_client(HTTP_TIMEOUT)?);
        let resolve = move |link: &Url| -> Result<Url, String> {
            let response = pages
                .borrow_mut()
                .get(link.as_str())
                .map_err(|e| e.to_string())?;
            Ok(response.url().clone())
        };
        let mut source = VideoLinks::new(
            &mut api,
            yt_dlp(args, args.cookies.clone()),
            &ledger,
            today(),
        )
        .with_resolver(Box::new(resolve));
        select(&mut source, &args.selection)?
    };
    finish(args, listing, &Mutex::new(api))
}

fn execute_reddit(args: &Args) -> Result<(), String> {
    if let Selection::ExpireFollowed { cited } = &args.selection {
        return execute_expiry(args, cited.as_deref());
    }
    let session_dir = env_value(&args.session_env, "the Reddit session folder")?;
    if !std::path::Path::new(&session_dir).is_dir() {
        return Err(format!(
            "{} does not name a folder; capture a Reddit login with the backup's \
             'Reddit login' first",
            args.session_env
        ));
    }
    let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let headless = !args.headed;
    let mut acquire = |request: &Request| {
        acquire(
            &session_dir,
            headless,
            REDDIT_MAX_PAGES,
            REDDIT_DELAY_SECS,
            request,
            Progress::Echo,
        )
    };
    match &args.selection {
        Selection::Export(dir) => execute_export(args, dir, &ledger, acquire),
        Selection::Followed => {
            let known = reddit_followed::known_posts(&ledger);
            let listing =
                reddit_followed::weekly(&mut acquire, known, today()).map_err(|e| e.to_string())?;
            print_warnings(&listing);
            finish(args, listing, &NoCopies)
        }
        _ => {
            let mut source = RedditSaved::new(acquire, reddit::known_saves(&ledger), today());
            let listing = select(&mut source, &args.selection)?;
            finish(args, listing, &NoCopies)
        }
    }
}

/// The backlog of a Reddit data export (#1665): saves the ledger has not
/// settled, fetched and written [`IDS_PER_CALL`] at a time. A dry run
/// counts them and measures the listing cap with one full walk.
fn execute_export<A>(
    args: &Args,
    dir: &std::path::Path,
    ledger: &Ledger,
    mut acquire: A,
) -> Result<(), String>
where
    A: FnMut(&Request) -> Result<dbs_connector_reddit::AcquireOutput, dbs_core::ConnectorError>,
{
    let export = reddit_export::load(dir)?;
    for bad in &export.bad_rows {
        eprintln!("bad row {bad}");
    }
    let known: std::collections::HashSet<String> =
        reddit::known_saves(ledger).into_iter().collect();
    let todo: Vec<String> = export
        .saves
        .iter()
        .filter(|id| !known.contains(*id))
        .cloned()
        .collect();
    println!(
        "export: {} posts, {} comments, {} bad rows; {} already ingested, {} to import",
        export.posts,
        export.comments,
        export.bad_rows.len(),
        export.saves.len() - todo.len(),
        todo.len()
    );
    if args.dry_run {
        let walk = acquire(&Request::Saved(Walk::default())).map_err(|e| e.to_string())?;
        let names: Vec<String> = walk
            .children
            .iter()
            .filter_map(|c| c.pointer("/data/name").and_then(serde_json::Value::as_str))
            .map(str::to_string)
            .collect();
        println!("{}", CapReport::new(&export, &names, walk.complete));
        return Ok(());
    }
    let cancel = install_stop_handler();
    let mut source = RedditSaved::new(acquire, Vec::new(), today());
    let mut total = Summary::default();
    let mut rejected = 0;
    for chunk in todo.chunks(IDS_PER_CALL) {
        if cancel.cancelled() {
            break;
        }
        let listing = match source.by_ids(chunk) {
            Ok(listing) => listing,
            Err(e) => {
                print_summary(&total, rejected);
                return Err(e.to_string());
            }
        };
        rejected += listing.rejected.len();
        add(&mut total, run_batch(args, listing, &NoCopies, &cancel)?);
    }
    print_summary(&total, rejected);
    Ok(())
}

/// Lists, and without `--dry-run` expires, the followed threads past
/// their time (#1666).
fn execute_expiry(args: &Args, cited: Option<&std::path::Path>) -> Result<(), String> {
    let cited = match cited {
        Some(path) => {
            let text =
                std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
            retention::parse_cited(&text)?
        }
        None => std::collections::HashSet::new(),
    };
    let now = chrono::Utc::now();
    if args.dry_run {
        let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
        print_verdicts(&retention::plan(&ledger, &cited, now));
        return Ok(());
    }
    let (mut ledger, _) = Ledger::open(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let verdicts = retention::plan(&ledger, &cited, now);
    print_verdicts(&verdicts);
    let expired =
        retention::expire(&mut ledger, &args.out, &verdicts).map_err(|e| e.to_string())?;
    println!(
        "expired {} (deleted {}, already gone {}), kept {}",
        expired.deleted + expired.already_gone,
        expired.deleted,
        expired.already_gone,
        verdicts.iter().filter(|v| v.kept.is_some()).count()
    );
    Ok(())
}

fn print_verdicts(verdicts: &[retention::Verdict]) {
    for verdict in verdicts {
        println!("{verdict}");
    }
    let expiring = verdicts.iter().filter(|v| v.kept.is_none()).count();
    eprintln!(
        "{expiring} to expire, {} kept, of {} followed threads past {} days",
        verdicts.len() - expiring,
        verdicts.len(),
        retention::RAW_TTL_DAYS
    );
}

/// YouTube lists only the videos the ledger has not settled, so it reads
/// the ledger before listing, as Reddit does for the saves it skips.
fn execute_youtube(args: &Args) -> Result<(), String> {
    let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let listing = {
        let mut source = youtube_source(args, &ledger, today())?;
        select(&mut source, &args.selection)?
    };
    finish(args, listing, &NoCopies)
}

fn youtube_source<'a>(
    args: &Args,
    ledger: &'a Ledger,
    clipped: NaiveDate,
) -> Result<YouTubeSource<'a>, String> {
    let cookies = args.cookies.as_ref().ok_or("youtube needs its cookies")?;
    let (cookie_file, browser) = match cookies {
        Cookies::File(path) => (Some(path.to_string_lossy().into_owned()), None),
        Cookies::Browser(name) => (None, Some(name.clone())),
    };
    let lists = YouTubeConnector::new(YouTubeConfig {
        extract_timeout: YT_DLP_TIMEOUT.as_secs(),
        cookies_from_browser: browser,
        ..YouTubeConfig::default()
    })
    .with_yt_dlp_bin(args.yt_dlp.clone());
    let videos = yt_dlp(args, Some(cookies.clone()));
    let source = YouTubeSource::new(lists, cookie_file, videos, ledger, clipped);
    let Some(path) = &args.allowlist else {
        return Ok(source);
    };
    let subscriptions = Subscriptions {
        allowlist: Allowlist::load(path)?,
        feeds: page_http_client(HTTP_TIMEOUT)?.rate_limit_per_min(FEEDS_PER_MIN),
        feed_base: Url::parse(YOUTUBE_BASE).map_err(|e| e.to_string())?,
    };
    Ok(source.with_subscriptions(subscriptions))
}

/// The per-video yt-dlp runner, with its own transient folder.
fn yt_dlp(args: &Args, cookies: Option<Cookies>) -> YtDlp {
    let work_dir =
        std::env::temp_dir().join(format!("dbs-pipeline-youtube-{}", std::process::id()));
    YtDlp::new(args.yt_dlp.clone(), cookies, YT_DLP_TIMEOUT, work_dir)
}

fn env_value(name: &str, what: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| format!("set {name} to {what}"))
}

fn select(source: &mut dyn Source, selection: &Selection) -> Result<Listing, String> {
    let listing = match selection {
        Selection::Ids(ids) => source.by_ids(ids),
        Selection::Newest(n) => source.newest(*n),
        other => return Err(format!("{other:?} is not a listing of this source")),
    }
    .map_err(|e| e.to_string())?;
    print_warnings(&listing);
    Ok(listing)
}

fn print_warnings(listing: &Listing) {
    for warning in &listing.warnings {
        eprintln!("warning: {warning}");
    }
}

/// A dry run's plan, or the batch run and its counts.
fn finish<C>(args: &Args, listing: Listing, copies: &C) -> Result<(), String>
where
    C: CopyStore + Sync + ?Sized,
{
    if args.dry_run {
        return dry_run(args, &listing);
    }
    let rejected = listing.rejected.len();
    let summary = run_batch(args, listing, copies, &install_stop_handler())?;
    print_summary(&summary, rejected);
    Ok(())
}

fn add(total: &mut Summary, more: Summary) {
    total.done += more.done;
    total.failed += more.failed;
    total.skipped += more.skipped;
    total.already_settled += more.already_settled;
    total.not_started += more.not_started;
}

fn print_summary(summary: &Summary, rejected: usize) {
    println!(
        "done {}, failed {}, skipped {}, settled earlier {}, not started {}, rejected {rejected}",
        summary.done, summary.failed, summary.skipped, summary.already_settled, summary.not_started
    );
}

fn today() -> NaiveDate {
    chrono::Utc::now().date_naive()
}

fn dry_run(args: &Args, listing: &Listing) -> Result<(), String> {
    let (mut ledger, report) =
        Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    eprintln!(
        "ledger: {} entries, {} unreadable",
        report.entries, report.unreadable
    );
    for line in plan(&mut ledger, listing) {
        println!("{line}");
    }
    Ok(())
}

fn run_batch<C>(
    args: &Args,
    listing: Listing,
    copies: &C,
    cancel: &CancelToken,
) -> Result<Summary, String>
where
    C: CopyStore + Sync + ?Sized,
{
    std::fs::create_dir_all(&args.out).map_err(|e| format!("{}: {e}", args.out.display()))?;
    let (ledger, report) = Ledger::open(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    if report.unreadable > 0 {
        eprintln!(
            "ledger: skipped {} unreadable line(s), likely a torn write",
            report.unreadable
        );
    }
    for rejected in &listing.rejected {
        let key = rejected.key.as_ref().map(ToString::to_string);
        eprintln!(
            "rejected {}: {}",
            key.as_deref().unwrap_or("-"),
            rejected.reason
        );
    }
    let batch = Batch {
        out_dir: args.out.clone(),
        clipped: today(),
        concurrency: args.concurrency,
        wayback_base: Url::parse(WAYBACK_BASE).map_err(|e| e.to_string())?,
        x_oembed_base: Url::parse(X_OEMBED_BASE).map_err(|e| e.to_string())?,
    };
    let pages = || page_http_client(HTTP_TIMEOUT);
    run(
        listing.items,
        &Mutex::new(ledger),
        copies,
        &pages,
        &batch,
        cancel,
    )
    .map_err(|e| e.to_string())
}

/// First Ctrl-C: stop taking items, let in-flight ones finish. Second:
/// exit at once (each ledger line is already synced, so it stays valid).
fn install_stop_handler() -> CancelToken {
    let cancel = CancelToken::new();
    let handler_cancel = cancel.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let installed = ctrlc::set_handler(move || {
        if hits.fetch_add(1, Ordering::SeqCst) == 0 {
            handler_cancel.cancel();
            eprintln!("\nStopping after the items in flight (Ctrl-C again to abort now).");
            return;
        }
        eprintln!("\nAborted.");
        std::process::exit(130);
    });
    if installed.is_err() {
        eprintln!("warning: could not install a Ctrl-C handler");
    }
    cancel
}

fn parse_args(mut it: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut source = SourceKind::Raindrop;
    let mut out = None;
    let mut ledger = None;
    let mut selection = None;
    let mut dry_run = false;
    let mut concurrency = 4;
    let mut token_env = "RAINDROP_TOKEN".to_string();
    let mut session_env = "REDDIT_SESSION_DIR".to_string();
    let mut headed = false;
    let mut ids = None;
    let mut cited = None;
    let mut cookies = None;
    let mut allowlist = None;
    let mut yt_dlp = "yt-dlp".to_string();
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--out" => out = Some(PathBuf::from(value()?)),
            "--ledger" => ledger = Some(PathBuf::from(value()?)),
            "--source" => source = parse_source(&value()?)?,
            "--ids" => {
                ids = Some(value()?);
                selection = None;
            }
            "--newest" => {
                ids = None;
                selection = Some(Selection::Newest(parse_positive(&value()?, "--newest")?))
            }
            "--export" => {
                ids = None;
                selection = Some(Selection::Export(PathBuf::from(value()?)));
            }
            "--followed" => {
                ids = None;
                selection = Some(Selection::Followed);
            }
            "--expire-followed" => {
                ids = None;
                selection = Some(Selection::ExpireFollowed { cited: None });
            }
            "--cited" => cited = Some(PathBuf::from(value()?)),
            "--concurrency" => concurrency = parse_positive(&value()?, "--concurrency")?.min(32),
            "--token-env" => token_env = value()?,
            "--session-env" => session_env = value()?,
            "--headed" => headed = true,
            "--cookies" => cookies = Some(Cookies::File(PathBuf::from(value()?))),
            "--cookies-from-browser" => cookies = Some(Cookies::Browser(value()?)),
            "--allowlist" => allowlist = Some(PathBuf::from(value()?)),
            "--yt-dlp" => yt_dlp = value()?,
            "--dry-run" => dry_run = true,
            other => return Err(format!("unknown argument {other}")),
        }
    }
    let out = out.ok_or("--out is required")?;
    if let Some(name) = out.file_name().and_then(|n| n.to_str()) {
        if SourceKind::parse(name).is_some() {
            return Err(format!(
                "--out is the raw root and notes go to <out>/{source}/; did you mean {}?",
                out.parent().unwrap_or(&out).display()
            ));
        }
    }
    if let Some(text) = ids {
        selection = Some(Selection::Ids(parse_ids(&text, source)?));
    }
    let selection = reddit_selection(
        selection.ok_or("one of --ids or --newest is required")?,
        source,
        cited,
    )?;
    if source == SourceKind::YouTube && cookies.is_none() {
        return Err("youtube needs --cookies or --cookies-from-browser".to_string());
    }
    Ok(Args {
        ledger: ledger.unwrap_or_else(|| out.join(LEDGER_FOLDER.as_str()).join("ledger.jsonl")),
        source,
        out,
        selection,
        dry_run,
        concurrency,
        token_env,
        session_env,
        headed,
        cookies,
        allowlist,
        yt_dlp,
    })
}

/// `--export`, `--followed` and `--expire-followed` are Reddit's own;
/// `--cited` goes only with `--expire-followed`.
fn reddit_selection(
    selection: Selection,
    source: SourceKind,
    cited: Option<PathBuf>,
) -> Result<Selection, String> {
    let reddit_only = matches!(
        selection,
        Selection::Export(_) | Selection::Followed | Selection::ExpireFollowed { .. }
    );
    if reddit_only && source != SourceKind::Reddit {
        return Err("--export, --followed and --expire-followed need --source reddit".to_string());
    }
    match selection {
        Selection::ExpireFollowed { .. } => Ok(Selection::ExpireFollowed { cited }),
        _ if cited.is_some() => Err("--cited goes with --expire-followed".to_string()),
        other => Ok(other),
    }
}

fn parse_source(text: &str) -> Result<SourceKind, String> {
    SourceKind::parse(text)
        .ok_or_else(|| format!("--source must be raindrop, reddit or youtube, got {text:?}"))
}

/// Each id must make a valid key for `source`; Raindrop ids are numbers.
fn parse_ids(text: &str, source: SourceKind) -> Result<Vec<String>, String> {
    let ids: Vec<String> = text
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| parse_id(s, source))
        .collect::<Result<_, _>>()?;
    if ids.is_empty() {
        return Err("--ids needs at least one id".to_string());
    }
    Ok(ids)
}

fn parse_id(text: &str, source: SourceKind) -> Result<String, String> {
    if source == SourceKind::Raindrop {
        return text
            .parse::<u64>()
            .map(|id| id.to_string())
            .map_err(|_| format!("bad id {text:?}"));
    }
    if source == SourceKind::YouTube {
        return VideoId::parse(text)
            .map(|id| id.to_string())
            .ok_or_else(|| format!("bad video id {text:?}"));
    }
    ItemKey::new(source, text)
        .map(|key| key.id().to_string())
        .map_err(|e| e.to_string())
}

fn parse_positive(text: &str, flag: &str) -> Result<usize, String> {
    match text.parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!("{flag} needs a positive number, got {text:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Args, String> {
        parse_args(list.iter().map(|s| s.to_string()))
    }

    #[test]
    fn parses_ids_and_defaults() {
        let a = args(&["--out", "o", "--ids", "1, 2,3"]).expect("args");
        assert!(matches!(a.selection, Selection::Ids(ref ids) if ids == &["1", "2", "3"]));
        assert_eq!(a.ledger, PathBuf::from("o/raindrop/ledger.jsonl"));
        assert_eq!(a.concurrency, 4);
        assert!(!a.dry_run);
    }

    #[test]
    fn rejects_bad_input() {
        assert!(args(&["--ids", "1"]).is_err());
        assert!(args(&["--out", "o"]).is_err());
        assert!(args(&["--out", "o", "--ids", "x"]).is_err());
        assert!(args(&["--out", "o", "--newest", "0"]).is_err());
        assert!(args(&["--out", "o", "--newest"]).is_err());
        assert!(args(&["--out", "o", "--newest", "5", "--bogus"]).is_err());
        let nested = args(&["--out", "raw/raindrop", "--newest", "5"]).unwrap_err();
        assert!(nested.contains("did you mean raw?"), "{nested}");
        assert!(args(&["--out", "o", "--newest", "5", "--source", "pocket"]).is_err());
    }

    #[test]
    fn youtube_needs_cookies_and_takes_video_ids() {
        let a = args(&[
            "--out",
            "o",
            "--source",
            "youtube",
            "--cookies",
            "c.txt",
            "--ids",
            "dQw4w9WgXcQ",
            "--allowlist",
            "allow.txt",
        ])
        .expect("args");
        assert_eq!(a.ledger, PathBuf::from("o/raindrop/ledger.jsonl"));
        assert!(matches!(a.selection, Selection::Ids(ref ids) if ids == &["dQw4w9WgXcQ"]));
        assert_eq!(a.cookies, Some(Cookies::File(PathBuf::from("c.txt"))));
        assert_eq!(a.allowlist, Some(PathBuf::from("allow.txt")));
        assert_eq!(a.yt_dlp, "yt-dlp");

        let no_cookies = args(&["--out", "o", "--source", "youtube", "--newest", "5"]);
        assert!(no_cookies.unwrap_err().contains("--cookies"));
        let numeric = args(&[
            "--out",
            "o",
            "--source",
            "youtube",
            "--cookies-from-browser",
            "firefox",
            "--ids",
            "123",
        ]);
        assert!(numeric.is_err());
        let raindrop = args(&["--out", "o", "--newest", "5", "--yt-dlp", "/bin/yt"])
            .expect("raindrop needs no cookies for its videos");
        assert_eq!(raindrop.cookies, None);
        assert_eq!(raindrop.yt_dlp, "/bin/yt");
    }

    #[test]
    fn reddit_uses_the_shared_ledger_and_its_own_ids() {
        let a = args(&[
            "--out", "o", "--ids", "t3_abc", "--source", "reddit", "--headed",
        ])
        .expect("args");
        assert_eq!(a.source, SourceKind::Reddit);
        assert!(matches!(a.selection, Selection::Ids(ref ids) if ids == &["t3_abc"]));
        assert_eq!(a.ledger, PathBuf::from("o/raindrop/ledger.jsonl"));
        assert_eq!(a.session_env, "REDDIT_SESSION_DIR");
        assert!(a.headed);
        assert!(args(&["--source", "reddit", "--out", "o", "--ids", "../x"]).is_err());
        let nested =
            args(&["--source", "reddit", "--out", "raw/reddit", "--newest", "5"]).unwrap_err();
        assert!(nested.contains("<out>/reddit/"), "{nested}");
    }

    #[test]
    fn reddits_own_selections_need_the_reddit_source() {
        let export = args(&["--out", "o", "--source", "reddit", "--export", "dl/export"]);
        assert_eq!(
            export.expect("export").selection,
            Selection::Export(PathBuf::from("dl/export"))
        );
        let followed = args(&[
            "--out",
            "o",
            "--source",
            "reddit",
            "--followed",
            "--dry-run",
        ]);
        let followed = followed.expect("followed");
        assert_eq!(followed.selection, Selection::Followed);
        assert!(followed.dry_run);
        let expire = args(&[
            "--out",
            "o",
            "--cited",
            "c.txt",
            "--source",
            "reddit",
            "--expire-followed",
        ]);
        assert_eq!(
            expire.expect("expire").selection,
            Selection::ExpireFollowed {
                cited: Some(PathBuf::from("c.txt"))
            }
        );
        assert!(args(&["--out", "o", "--followed"])
            .unwrap_err()
            .contains("--source reddit"));
        assert!(args(&["--out", "o", "--export", "d"]).is_err());
        let stray = args(&[
            "--out",
            "o",
            "--source",
            "reddit",
            "--followed",
            "--cited",
            "c",
        ]);
        assert!(stray.unwrap_err().contains("--cited"));
    }
}
