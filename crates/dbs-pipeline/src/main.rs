//! `dbs-pipeline`: run (or dry-run) one knowledge-pipeline batch.
//!
//! ```text
//! dbs-pipeline --out DIR (--ids 1,2,3 | --newest N) [--source raindrop|reddit|youtube]
//!              [--dry-run] [--ledger PATH] [--concurrency 4]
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
//! `--source reddit --newest N` ingests up to N saves made since the
//! newest one in the ledger, oldest first, through the logged-in browser
//! session the Reddit backup connector captured (`REDDIT_SESSION_DIR`).
//! Run it daily: Reddit lists only the newest ~1,000 saves.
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
use dbs_connector_reddit::{acquire_saved, Walk};
use dbs_connector_youtube::{YouTubeConfig, YouTubeConnector};
use dbs_core::CancelToken;
use dbs_pipeline::fetch::{page_http_client, CopyStore, NoCopies};
use dbs_pipeline::ledger::Ledger;
use dbs_pipeline::plan::plan;
use dbs_pipeline::reddit::{self, RedditSaved};
use dbs_pipeline::runner::{run, Batch};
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
/// The Reddit backup's defaults: pages of the saved feed walked at most,
/// and seconds between Reddit requests.
const REDDIT_MAX_PAGES: u32 = 100;
const REDDIT_DELAY_SECS: f64 = 2.0;
/// Where every source's ledger lives by default (see the module docs).
const LEDGER_FOLDER: SourceKind = SourceKind::Raindrop;

#[derive(Debug)]
enum Selection {
    Ids(Vec<String>),
    Newest(usize),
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
[--cookies FILE | --cookies-from-browser NAME] [--allowlist FILE] [--yt-dlp BIN]";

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
    run_batch(args, listing, &Mutex::new(api))
}

fn execute_reddit(args: &Args) -> Result<(), String> {
    let session_dir = env_value(&args.session_env, "the Reddit session folder")?;
    if !std::path::Path::new(&session_dir).is_dir() {
        return Err(format!(
            "{} does not name a folder; capture a Reddit login with the backup's \
             'Reddit login' first",
            args.session_env
        ));
    }
    let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let stop_at = reddit::stop_at(&ledger);
    let headless = !args.headed;
    let acquire = |walk: &Walk| {
        acquire_saved(
            &session_dir,
            headless,
            REDDIT_MAX_PAGES,
            REDDIT_DELAY_SECS,
            walk,
        )
    };
    let mut source = RedditSaved::new(acquire, stop_at, today());
    let listing = select(&mut source, &args.selection)?;
    if args.dry_run {
        return dry_run(args, &listing);
    }
    run_batch(args, listing, &NoCopies)
}

/// YouTube lists only the videos the ledger has not settled, so it reads
/// the ledger before listing, as Reddit does for its stop point.
fn execute_youtube(args: &Args) -> Result<(), String> {
    let (ledger, _) = Ledger::read_only(&args.ledger).map_err(|e| format!("ledger: {e}"))?;
    let listing = {
        let mut source = youtube_source(args, &ledger, today())?;
        select(&mut source, &args.selection)?
    };
    if args.dry_run {
        return dry_run(args, &listing);
    }
    run_batch(args, listing, &NoCopies)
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
    }
    .map_err(|e| e.to_string())?;
    for warning in &listing.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(listing)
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

fn run_batch<C>(args: &Args, listing: Listing, copies: &C) -> Result<(), String>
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
    let cancel = install_stop_handler();
    let pages = || page_http_client(HTTP_TIMEOUT);
    let summary = run(
        listing.items,
        &Mutex::new(ledger),
        copies,
        &pages,
        &batch,
        &cancel,
    )
    .map_err(|e| e.to_string())?;
    println!(
        "done {}, failed {}, skipped {}, settled earlier {}, not started {}",
        summary.done, summary.failed, summary.skipped, summary.already_settled, summary.not_started
    );
    Ok(())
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
    if source == SourceKind::YouTube && cookies.is_none() {
        return Err("youtube needs --cookies or --cookies-from-browser".to_string());
    }
    Ok(Args {
        ledger: ledger.unwrap_or_else(|| out.join(LEDGER_FOLDER.as_str()).join("ledger.jsonl")),
        source,
        out,
        selection: selection.ok_or("one of --ids or --newest is required")?,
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
}
