//! `dbs research ...`: ad-hoc YouTube-to-NotebookLM pipelines (not backups).
//! Compiled only with the `research` Cargo feature.

use std::path::{Path, PathBuf};

use clap::Subcommand;
use dbs_core::service::BackupService;
use dbs_core::{load_config, ItemRow, SqliteStorage, Storage, SubprocessRunner};
use dbs_research::models::{ResearchError, ResearchResult, VideoMeta};
use dbs_research::notebooklm::UnimplementedClient;
use dbs_research::pipeline::{run_pipeline, run_pipeline_for_videos, SynthesisOptions};
use dbs_research::report::render_report;
use serde_json::Value;

use crate::{build_registry, report_config_error, CONFIG_ERROR_EXIT_CODE};

#[derive(Subcommand)]
pub enum Command {
    /// Search YouTube, feed videos into a NotebookLM notebook, write a
    /// markdown research report.
    Youtube {
        /// Research topic, e.g. "home espresso brewing".
        topic: String,
        /// Search query variant (repeatable). Default: one query derived
        /// from TOPIC.
        #[arg(long, short = 'q')]
        query: Vec<String>,
        /// Results to fetch per search query.
        #[arg(long, default_value_t = 10)]
        per_query_count: u32,
        /// Final video count after dedup/rank.
        #[arg(long, default_value_t = 10)]
        count: u32,
        /// Recency filter in months; 0 disables it.
        #[arg(long, default_value_t = 6)]
        months: u32,
        /// Repeatable; replaces the default 5-question analysis set.
        #[arg(long)]
        question: Vec<String>,
        /// Also generate a NotebookLM infographic.
        #[arg(long)]
        infographic: bool,
        #[arg(long, default_value = "landscape")]
        infographic_orientation: String,
        /// Output markdown path (default: ./<slug>.md).
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long)]
        notebook_name: Option<String>,
        /// NotebookLM storageState JSON (default: the web UI's captured
        /// login, else `notebooklm login`'s own file).
        #[arg(long)]
        auth_state: Option<PathBuf>,
    },
    /// Send already backed-up YouTube videos through NotebookLM and write
    /// a markdown research report.
    #[command(name = "youtube-backup")]
    YoutubeBackup {
        /// Research topic, e.g. "home espresso brewing".
        topic: String,
        /// Configured YouTube source name (repeatable). Default: every
        /// youtube source.
        #[arg(long, short = 's')]
        source: Vec<String>,
        /// Only videos from this list (watch-later, liked,
        /// playlist:<title>). Repeatable.
        #[arg(long, short = 'l')]
        list: Vec<String>,
        /// Max videos to send to NotebookLM.
        #[arg(long, default_value_t = 10)]
        count: u32,
        /// Repeatable; replaces the default 5-question analysis set.
        #[arg(long)]
        question: Vec<String>,
        /// Also generate a NotebookLM infographic.
        #[arg(long)]
        infographic: bool,
        #[arg(long, default_value = "landscape")]
        infographic_orientation: String,
        /// Output markdown path (default: ./<slug>.md).
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long)]
        notebook_name: Option<String>,
        /// NotebookLM storageState JSON (default: the web UI's captured
        /// login, else `notebooklm login`'s own file).
        #[arg(long)]
        auth_state: Option<PathBuf>,
    },
}

/// Dispatches a `research` subcommand; returns the process exit code.
pub fn run(sub: Command, config: &Path) -> i32 {
    match sub {
        Command::Youtube {
            topic,
            query,
            per_query_count,
            count,
            months,
            question,
            infographic,
            infographic_orientation,
            out,
            notebook_name,
            auth_state,
        } => cmd_research_youtube(YoutubeResearchArgs {
            topic,
            query,
            per_query_count,
            count,
            months,
            question,
            infographic,
            infographic_orientation,
            out,
            notebook_name,
            auth_state,
        }),
        Command::YoutubeBackup {
            topic,
            source,
            list,
            count,
            question,
            infographic,
            infographic_orientation,
            out,
            notebook_name,
            auth_state,
        } => cmd_research_youtube_backup(
            config,
            YoutubeBackupResearchArgs {
                topic,
                source,
                list,
                count,
                question,
                infographic,
                infographic_orientation,
                out,
                notebook_name,
                auth_state,
            },
        ),
    }
}

/// Mirrors the reference's `_slugify`: lowercase, runs of non-`[a-z0-9]`
/// collapse to a single `-`, leading/trailing `-` trimmed; `"research"`
/// if that leaves nothing.
fn slugify(text: &str) -> String {
    let mut slug = String::new();
    let mut last_was_dash = false;
    for ch in text.to_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch);
            last_was_dash = false;
        } else if !last_was_dash && !slug.is_empty() {
            slug.push('-');
            last_was_dash = true;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    if slug.is_empty() {
        "research".to_string()
    } else {
        slug
    }
}

struct YoutubeResearchArgs {
    topic: String,
    query: Vec<String>,
    per_query_count: u32,
    count: u32,
    months: u32,
    question: Vec<String>,
    infographic: bool,
    infographic_orientation: String,
    out: Option<PathBuf>,
    notebook_name: Option<String>,
    auth_state: Option<PathBuf>,
}

/// Mirrors the reference's `research youtube` command: live YouTube
/// search (`dbs_research::youtube_search`, a real `yt-dlp` subprocess)
/// feeding a NotebookLM notebook (`dbs_research::pipeline::run_pipeline`).
/// Every real run still fails cleanly at the NotebookLM step —
/// `dbs_research::notebooklm::UnimplementedClient` is the only
/// concrete `NotebookLmClient` this port has; Decision 4's real
/// `nlm`/`notebooklm-mcp` adapter is deferred pending that tool's
/// confirmed CLI surface (#84) — same boundary issue #99 draws around
/// browser-auth capture. Progress lines go to stderr as they arrive
/// (search progress, notebook creation, per-video indexing, each
/// analysis question), matching `cmd_backup`'s own stderr-progress
/// convention; the report is written to `--out` (default `./<slug>.md`)
/// only on success.
fn cmd_research_youtube(args: YoutubeResearchArgs) -> i32 {
    let slug = slugify(&args.topic);
    let out_path = args
        .out
        .unwrap_or_else(|| PathBuf::from(format!("{slug}.md")));
    let queries = if args.query.is_empty() {
        vec![args.topic.clone()]
    } else {
        args.query
    };
    if let Some(path) = &args.auth_state {
        // `UnimplementedClient` takes no construction arguments today,
        // so there's nothing yet to thread this into — noted so the
        // flag isn't silently swallowed once given.
        eprintln!(
            "(auth state: {}; not yet consumed — no real NotebookLM adapter exists)",
            path.display()
        );
    }

    let options = SynthesisOptions {
        questions: (!args.question.is_empty()).then_some(args.question),
        notebook_name: args.notebook_name,
        infographic: args.infographic,
        infographic_orientation: (!args.infographic_orientation.is_empty())
            .then_some(args.infographic_orientation),
        infographic_path: None,
    };
    let mut client = UnimplementedClient;
    let result = run_pipeline(
        &args.topic,
        &queries,
        args.per_query_count,
        args.count as usize,
        Some(args.months),
        options,
        &mut client,
        |line| eprintln!("{line}"),
    );
    report_research_result(result, &out_path)
}

struct YoutubeBackupResearchArgs {
    topic: String,
    source: Vec<String>,
    list: Vec<String>,
    count: u32,
    question: Vec<String>,
    infographic: bool,
    infographic_orientation: String,
    out: Option<PathBuf>,
    notebook_name: Option<String>,
    auth_state: Option<PathBuf>,
}

/// Mirrors the reference's `research youtube-backup` command: video
/// *selection* queries already backed-up items via
/// [`BackupService::select_youtube_backup_videos`] (reporting the
/// reference's own "no videos matched" error when nothing does), then
/// [`item_row_to_video_meta`] converts each selected row into a
/// `dbs_research::VideoMeta` and [`dbs_research::pipeline::run_pipeline_for_videos`]
/// sends them through NotebookLM — same clean-failure boundary as
/// `research youtube` (see that function's doc-comment): every real
/// run still fails at `UnimplementedClient`, pending #84's adapter.
fn cmd_research_youtube_backup(config_path: &Path, args: YoutubeBackupResearchArgs) -> i32 {
    let cfg = match load_config(config_path) {
        Ok(cfg) => cfg,
        Err(e) => return report_config_error(&e),
    };
    let mut storage = match SqliteStorage::open(&cfg.database_location()) {
        Ok(s) => s,
        Err(e) => return report_config_error(&e),
    };
    if let Err(e) = storage.migrate() {
        return report_config_error(&e);
    }
    let registry = build_registry(&cfg);
    let runner = SubprocessRunner::new(&cfg);
    let service = BackupService::new(&mut storage, &cfg, &registry, &runner);

    let sources = if args.source.is_empty() {
        None
    } else {
        Some(args.source.as_slice())
    };
    let lists = if args.list.is_empty() {
        None
    } else {
        Some(args.list.as_slice())
    };
    let rows = match service.select_youtube_backup_videos(sources, lists, Some(args.count as usize))
    {
        Ok(v) => v,
        Err(e) => return report_config_error(&e),
    };
    if rows.is_empty() {
        let scope = if args.source.is_empty() {
            "any youtube source".to_string()
        } else {
            format!("source(s) {}", args.source.join(", "))
        };
        let list_note = if args.list.is_empty() {
            String::new()
        } else {
            format!(", list(s) {}", args.list.join(", "))
        };
        eprintln!(
            "No backed-up YouTube videos matched ({scope}{list_note}). Run `dbs backup` on a \
             youtube source first."
        );
        return CONFIG_ERROR_EXIT_CODE;
    }
    let videos: Vec<VideoMeta> = rows.iter().filter_map(item_row_to_video_meta).collect();
    let source_label = if args.source.is_empty() {
        "backed-up youtube sources".to_string()
    } else {
        args.source.join(", ")
    };

    let slug = slugify(&args.topic);
    let out_path = args
        .out
        .unwrap_or_else(|| PathBuf::from(format!("{slug}.md")));
    if let Some(path) = &args.auth_state {
        eprintln!(
            "(auth state: {}; not yet consumed — no real NotebookLM adapter exists)",
            path.display()
        );
    }

    let options = SynthesisOptions {
        questions: (!args.question.is_empty()).then_some(args.question),
        notebook_name: args.notebook_name,
        infographic: args.infographic,
        infographic_orientation: (!args.infographic_orientation.is_empty())
            .then_some(args.infographic_orientation),
        infographic_path: None,
    };
    let mut client = UnimplementedClient;
    let result = run_pipeline_for_videos(
        &args.topic,
        videos,
        &source_label,
        options,
        &mut client,
        |line| eprintln!("{line}"),
    );
    report_research_result(result, &out_path)
}

/// Converts one backed-up YouTube item row (from
/// [`BackupService::select_youtube_backup_videos`]) into a
/// `dbs-research` [`dbs_research::VideoMeta`]. Duplicated from
/// `dbs-web`'s identical helper (`crates/dbs-web/src/api.rs`) rather
/// than hoisted to a shared crate — the two crates don't otherwise
/// depend on each other in that direction, and it's a few lines; same
/// precedent as `dbs-web::setup::find_python`'s own duplication of a
/// `dbs-cli` helper. `subscriber_count`/`upload_date` are always
/// `None`: the youtube connector's own handshake never captures them,
/// only `id`/`title`/`channel`/`view_count`/`duration_seconds` —
/// `VideoMeta::engagement()` already treats a missing subscriber count
/// as "rank last," not an error.
fn item_row_to_video_meta(row: &ItemRow) -> Option<VideoMeta> {
    let raw = row.get("raw").and_then(Value::as_object)?;
    let id = raw.get("id").and_then(Value::as_str)?.trim().to_string();
    if id.is_empty() {
        return None;
    }
    let title = row
        .get("title")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| id.clone());
    let url = row
        .get("url")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("https://www.youtube.com/watch?v={id}"));
    Some(VideoMeta {
        id,
        title,
        url,
        channel: raw
            .get("channel")
            .and_then(Value::as_str)
            .map(str::to_string),
        subscriber_count: None,
        view_count: raw.get("view_count").and_then(Value::as_i64),
        duration_seconds: raw.get("duration_seconds").and_then(Value::as_i64),
        upload_date: None,
    })
}

/// Shared success/failure handling for both `research` subcommands:
/// writes the rendered report to `out_path` and prints a summary line
/// on success; prints the error and returns [`CONFIG_ERROR_EXIT_CODE`]
/// otherwise — including the expected-today case where the pipeline
/// reaches `UnimplementedClient` and fails cleanly there.
fn report_research_result(result: Result<ResearchResult, ResearchError>, out_path: &Path) -> i32 {
    let result = match result {
        Ok(r) => r,
        Err(e) => {
            eprintln!("dbs research: {e}");
            return CONFIG_ERROR_EXIT_CODE;
        }
    };
    let report = render_report(&result);
    if let Err(e) = std::fs::write(out_path, report) {
        eprintln!("dbs research: failed to write {}: {e}", out_path.display());
        return CONFIG_ERROR_EXIT_CODE;
    }
    println!(
        "Wrote report to {} ({}/{} videos indexed)",
        out_path.display(),
        result.indexed_videos().len(),
        result.outcomes.len(),
    );
    0
}
