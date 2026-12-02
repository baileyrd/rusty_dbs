//! `dbs-pipeline`: run (or dry-run) one knowledge-pipeline batch.
//!
//! ```text
//! dbs-pipeline --out DIR (--ids A,B,C | --newest N) [--dry-run]
//!              [--source raindrop|youtube] [--ledger PATH] [--concurrency 4]
//!              [--token-env RAINDROP_TOKEN]
//!              [--cookies FILE | --cookies-from-browser NAME]
//!              [--allowlist FILE] [--yt-dlp BIN]
//! ```
//!
//! `--out` is the raw root (such as `~/knowledge/raw`): notes go to
//! `<out>/<source>/<id>.md` and the ledger defaults to
//! `<out>/<source>/ledger.jsonl` (for Raindrop, where batch 1 left it).
//! An `--out` that already names a source folder is refused, so notes
//! never land in `raindrop/raindrop/`.
//!
//! The source defaults to Raindrop, whose token is read from the
//! environment and never printed. YouTube (#1667) needs the account's
//! cookies; `--newest N` reads the N newest of Liked and of Watch Later,
//! `--ids` takes video ids. `--allowlist FILE` (one channel id a line)
//! also reads subscribed channels' uploads (#1668): allowlisted channels
//! get transcripts, the rest metadata-only notes.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::NaiveDate;
use dbs_clip::youtube::VideoId;
use dbs_connector_youtube::{YouTubeConfig, YouTubeConnector};
use dbs_core::CancelToken;
use dbs_pipeline::fetch::{page_http_client, CopyStore, NoCopies};
use dbs_pipeline::ledger::{Ledger, LoadReport};
use dbs_pipeline::plan::plan;
use dbs_pipeline::runner::{run, Batch};
use dbs_pipeline::source::{api_http_client, Listing, RaindropApi, Source, SourceKind};
use dbs_pipeline::youtube::{Allowlist, Cookies, Subscriptions, YouTubeSource, YtDlp};
use url::Url;

const RAINDROP_BASE: &str = "https://api.raindrop.io/";
const WAYBACK_BASE: &str = "https://archive.org/";
const YOUTUBE_BASE: &str = "https://www.youtube.com/";
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// One yt-dlp call: a list's flat extraction, or one video.
const YT_DLP_TIMEOUT: Duration = Duration::from_secs(600);
/// Upload feeds fetched a minute.
const FEEDS_PER_MIN: u32 = 60;

#[derive(Debug)]
enum Selection {
    Ids(Vec<String>),
    Newest(usize),
}

#[derive(Debug)]
struct Args {
    out: PathBuf,
    ledger: PathBuf,
    selection: Selection,
    dry_run: bool,
    concurrency: usize,
    source: SourceArgs,
}

/// What each source needs besides the common flags.
#[derive(Debug)]
enum SourceArgs {
    Raindrop { token_env: String },
    YouTube(YouTubeArgs),
}

#[derive(Debug)]
struct YouTubeArgs {
    cookies: Cookies,
    allowlist: Option<PathBuf>,
    yt_dlp: String,
}

const USAGE: &str = "usage: dbs-pipeline --out RAW_ROOT (--ids A,B,C | --newest N) [--dry-run] \
[--source raindrop|youtube] [--ledger PATH] [--concurrency N] [--token-env NAME] \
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
    match &args.source {
        SourceArgs::Raindrop { token_env } => execute_raindrop(args, token_env),
        SourceArgs::YouTube(youtube) => execute_youtube(args, youtube),
    }
}

fn select(source: &mut dyn Source, selection: &Selection) -> Result<Listing, String> {
    match selection {
        Selection::Ids(ids) => source.by_ids(ids),
        Selection::Newest(n) => source.newest(*n),
    }
    .map_err(|e| e.to_string())
}

fn execute_raindrop(args: &Args, token_env: &str) -> Result<(), String> {
    let token = std::env::var(token_env)
        .ok()
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| format!("set {token_env} to a Raindrop API token"))?;
    let base = Url::parse(RAINDROP_BASE).map_err(|e| e.to_string())?;
    let mut api = RaindropApi::new(
        api_http_client(HTTP_TIMEOUT).map_err(|e| e.to_string())?,
        base,
        token,
    );
    let listing = select(&mut api, &args.selection)?;
    let ledger = load_ledger(args)?;
    finish(args, ledger, listing, &Mutex::new(api))
}

/// YouTube lists only the videos the ledger has not settled, so the
/// ledger is loaded first.
fn execute_youtube(args: &Args, youtube: &YouTubeArgs) -> Result<(), String> {
    let ledger = load_ledger(args)?;
    let listing = {
        let mut source = youtube_source(youtube, &ledger, today())?;
        select(&mut source, &args.selection)?
    };
    finish(args, ledger, listing, &NoCopies)
}

fn youtube_source<'a>(
    youtube: &YouTubeArgs,
    ledger: &'a Ledger,
    clipped: NaiveDate,
) -> Result<YouTubeSource<'a>, String> {
    let (cookie_file, browser) = match &youtube.cookies {
        Cookies::File(path) => (Some(path.to_string_lossy().into_owned()), None),
        Cookies::Browser(name) => (None, Some(name.clone())),
    };
    let lists = YouTubeConnector::new(YouTubeConfig {
        extract_timeout: YT_DLP_TIMEOUT.as_secs(),
        cookies_from_browser: browser,
        ..YouTubeConfig::default()
    })
    .with_yt_dlp_bin(youtube.yt_dlp.clone());
    let work_dir =
        std::env::temp_dir().join(format!("dbs-pipeline-youtube-{}", std::process::id()));
    let videos = YtDlp::new(
        youtube.yt_dlp.clone(),
        youtube.cookies.clone(),
        YT_DLP_TIMEOUT,
        work_dir,
    );
    let source = YouTubeSource::new(lists, cookie_file, videos, ledger, clipped);
    let Some(path) = &youtube.allowlist else {
        return Ok(source);
    };
    let subscriptions = Subscriptions {
        allowlist: Allowlist::load(path)?,
        feeds: page_http_client(HTTP_TIMEOUT)?.rate_limit_per_min(FEEDS_PER_MIN),
        feed_base: Url::parse(YOUTUBE_BASE).map_err(|e| e.to_string())?,
    };
    Ok(source.with_subscriptions(subscriptions))
}

fn today() -> NaiveDate {
    chrono::Utc::now().date_naive()
}

/// Read-only for a dry run; otherwise opened for appending.
fn load_ledger(args: &Args) -> Result<Ledger, String> {
    let (ledger, report) = if args.dry_run {
        Ledger::read_only(&args.ledger)
    } else {
        Ledger::open(&args.ledger)
    }
    .map_err(|e| format!("ledger: {e}"))?;
    report_load(args, report);
    Ok(ledger)
}

fn report_load(args: &Args, report: LoadReport) {
    if args.dry_run {
        eprintln!(
            "ledger: {} entries, {} unreadable",
            report.entries, report.unreadable
        );
        return;
    }
    if report.unreadable > 0 {
        eprintln!(
            "ledger: skipped {} unreadable line(s), likely a torn write",
            report.unreadable
        );
    }
}

/// Prints the plan for a dry run, else runs the batch.
fn finish<C>(args: &Args, mut ledger: Ledger, listing: Listing, copies: &C) -> Result<(), String>
where
    C: CopyStore + Sync + ?Sized,
{
    if args.dry_run {
        for line in plan(&mut ledger, &listing) {
            println!("{line}");
        }
        return Ok(());
    }
    run_batch(args, ledger, listing, copies)
}

fn run_batch<C>(args: &Args, ledger: Ledger, listing: Listing, copies: &C) -> Result<(), String>
where
    C: CopyStore + Sync + ?Sized,
{
    std::fs::create_dir_all(&args.out).map_err(|e| format!("{}: {e}", args.out.display()))?;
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
    let mut out = None;
    let mut ledger = None;
    let mut selection = None;
    let mut dry_run = false;
    let mut concurrency = 4;
    let mut token_env = "RAINDROP_TOKEN".to_string();
    let mut source = SourceKind::Raindrop;
    let mut ids = None;
    let mut cookies = None;
    let mut allowlist = None;
    let mut yt_dlp = "yt-dlp".to_string();
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--out" => out = Some(PathBuf::from(value()?)),
            "--ledger" => ledger = Some(PathBuf::from(value()?)),
            "--ids" => ids = Some(value()?),
            "--source" => {
                let name = value()?;
                source = SourceKind::parse(&name).ok_or(format!("unknown source {name:?}"))?;
            }
            "--cookies" => cookies = Some(Cookies::File(PathBuf::from(value()?))),
            "--cookies-from-browser" => cookies = Some(Cookies::Browser(value()?)),
            "--allowlist" => allowlist = Some(PathBuf::from(value()?)),
            "--yt-dlp" => yt_dlp = value()?,
            "--newest" => {
                selection = Some(Selection::Newest(parse_positive(&value()?, "--newest")?))
            }
            "--concurrency" => concurrency = parse_positive(&value()?, "--concurrency")?.min(32),
            "--token-env" => token_env = value()?,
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
    let source_args = match source {
        SourceKind::Raindrop => SourceArgs::Raindrop { token_env },
        SourceKind::YouTube => SourceArgs::YouTube(YouTubeArgs {
            cookies: cookies.ok_or("youtube needs --cookies or --cookies-from-browser")?,
            allowlist,
            yt_dlp,
        }),
        SourceKind::Reddit => {
            return Err("the reddit source is not wired into the CLI yet".to_string())
        }
    };
    Ok(Args {
        ledger: ledger.unwrap_or_else(|| out.join(source.as_str()).join("ledger.jsonl")),
        out,
        selection: selection.ok_or("one of --ids or --newest is required")?,
        dry_run,
        concurrency,
        source: source_args,
    })
}

/// Ids in the source's own spelling: Raindrop numbers, YouTube video
/// ids. Anything else is refused here.
fn parse_ids(text: &str, source: SourceKind) -> Result<Vec<String>, String> {
    let valid = |s: &str| match source {
        SourceKind::Raindrop => s.parse::<u64>().ok().map(|id| id.to_string()),
        _ => VideoId::parse(s).map(|id| id.to_string()),
    };
    let ids: Vec<String> = text
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| valid(s).ok_or_else(|| format!("bad id {s:?}")))
        .collect::<Result<_, _>>()?;
    if ids.is_empty() {
        return Err("--ids needs at least one id".to_string());
    }
    Ok(ids)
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
        assert_eq!(a.ledger, PathBuf::from("o/youtube/ledger.jsonl"));
        assert!(matches!(a.selection, Selection::Ids(ref ids) if ids == &["dQw4w9WgXcQ"]));
        let SourceArgs::YouTube(youtube) = &a.source else {
            panic!("not youtube: {:?}", a.source);
        };
        assert_eq!(youtube.cookies, Cookies::File(PathBuf::from("c.txt")));
        assert_eq!(youtube.allowlist, Some(PathBuf::from("allow.txt")));
        assert_eq!(youtube.yt_dlp, "yt-dlp");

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
        assert!(args(&["--out", "o", "--source", "pocket", "--newest", "5"]).is_err());
        assert!(args(&["--out", "o", "--source", "reddit", "--newest", "5"]).is_err());
    }
}
