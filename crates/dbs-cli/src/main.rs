//! `dbs` — the command-line interface for rusty_dbs.
//!
//! Mirrors `src/dbs/cli.py`'s entry point in baileyrd/Daily-Backup-System
//! (pinned `@6cc6491`): a thin renderer over `dbs_core::service::BackupService`
//! — this binary is the only place permitted to read argv, print, or set
//! exit codes; every real behavior lives in `dbs-core` so a future web/API
//! layer can reuse it unchanged.
//!
//! Every subcommand is fully implemented and dispatches to real
//! `dbs-core` behavior: `backup`, `status`, `history`, `items`, `stats`,
//! `export*`, `decrypt`, `sources`, `connectors`, `doctor`,
//! `update-ytdlp`, `maintain`, `schedule`, `serve`, `capture`,
//! `research`, and `version`. `dbs init` was the first one wired
//! (#63); the rest landed across the CLI-cluster issues tracked in
//! `gap-analysis.md` and are all closed.
//!
//! Exit codes, matching the reference's documented convention
//! (cron-friendly):
//! ```text
//! 0  all requested work succeeded
//! 1  a subcommand-specific failure not covered by 2-5 below
//!    (e.g. `dbs decrypt` refusing to overwrite an existing file)
//! 2  at least one source ended `partial`
//! 3  at least one source `failed`
//! 4  configuration error
//! 5  no such source
//! ```

use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use clap::{Parser, Subcommand};

use dbs_core::service::{BackupAllOptions, BackupService, BackupSourceOptions, ProgressSink};
use dbs_core::{
    load_config, parse_iso, write_scaffolding, BackupRunError, CancelToken, Config,
    ConnectorRegistry, DbsError, ExportQuery, ItemRow, ProgressEvent, ProgressPhase, RunResult,
    RunStatus, SqliteStorage, Storage, SubprocessRunner, CURRENT_API_VERSION,
};

#[cfg(feature = "research")]
mod research;

mod backup;
mod export;
mod inspect;
mod ops;
mod serve;
mod sources;

use backup::*;
use export::*;
use inspect::*;
use ops::*;
use serve::*;
use sources::*;

const STUB_EXIT_CODE: i32 = 1;
const CONFIG_ERROR_EXIT_CODE: i32 = 4;

#[derive(Parser)]
#[command(
    name = "dbs",
    version,
    about = "Daily Backup System — incremental, multi-source backups into SQLite.",
    propagate_version = true
)]
struct Cli {
    /// Path to the config file (TOML).
    #[arg(
        long,
        short = 'c',
        env = "DBS_CONFIG",
        default_value = "dbs.toml",
        global = true
    )]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create a config + .env.example and initialize the database. Idempotent.
    Init {
        /// Overwrite an existing config.
        #[arg(long)]
        force: bool,
    },
    /// Back up one source, or every enabled source with --all.
    Backup {
        /// Source name (omit with --all).
        source: Option<String>,
        /// Back up every enabled source.
        #[arg(long = "all")]
        all_sources: bool,
        /// With --all: skip a source whose schedule cadence hasn't elapsed.
        #[arg(long)]
        only_due: bool,
        /// With --all: run up to N sources concurrently (default: the
        /// config's `parallel` key, itself defaulting to 1).
        #[arg(long)]
        parallel: Option<u32>,
        /// Full refetch, ignore cursor.
        #[arg(long)]
        force_full: bool,
        /// Force a reconcile (edits + deletions).
        #[arg(long)]
        reconcile: bool,
        /// Show the chosen mode without running.
        #[arg(long)]
        dry_run: bool,
        /// Stop after N items (smoke tests / first-run bound).
        #[arg(long)]
        limit: Option<u32>,
        /// Show a live progress line on stderr (default: auto — on for a TTY).
        #[arg(long, conflicts_with = "no_progress")]
        progress: bool,
        /// Never show the live progress line.
        #[arg(long)]
        no_progress: bool,
    },
    /// Show each configured source's last-run summary.
    Status {
        /// Limit to one source (omit for every configured source).
        source: Option<String>,
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Show recent run history.
    History {
        /// Limit to one source (omit for every source).
        source: Option<String>,
        /// Show at most N runs.
        #[arg(long, short = 'n', default_value_t = 20)]
        limit: u32,
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Browse backed-up items, or show one item's full detail by id.
    Items {
        /// Show one item's full detail (raw payload + media list)
        /// instead of listing.
        #[arg(value_name = "ID")]
        item_id: Option<i64>,
        /// Filter by source name (repeatable).
        #[arg(long = "source")]
        source: Vec<String>,
        /// Filter by item kind (repeatable).
        #[arg(long = "type")]
        item_type: Vec<String>,
        /// Full-text search over titles and bodies.
        #[arg(long = "search", short = 'q')]
        search: Option<String>,
        /// Only items created on/after (YYYY-MM-DD or full ISO-8601).
        #[arg(long)]
        since: Option<String>,
        /// Only items created on/before.
        #[arg(long)]
        until: Option<String>,
        #[arg(long)]
        include_deleted: bool,
        /// Page size.
        #[arg(long, short = 'n', default_value_t = 50)]
        limit: u32,
        /// Skip the first N matches (pagination).
        #[arg(long, default_value_t = 0)]
        offset: u32,
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Aggregate item/source statistics.
    Stats {
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Export items to a file in the given format.
    Export {
        /// Output file (or .zip for archive/obsidian).
        #[arg(long = "out", short = 'o')]
        out: PathBuf,
        /// json|ndjson|csv|markdown|archive|obsidian|wiki.
        #[arg(long = "format", short = 'f', default_value = "ndjson")]
        format: String,
        /// Filter by source name (repeatable).
        #[arg(long = "source")]
        source: Vec<String>,
        /// Filter by item kind (repeatable).
        #[arg(long = "type")]
        item_type: Vec<String>,
        /// Only items created on/after (YYYY-MM-DD or full ISO-8601).
        #[arg(long)]
        since: Option<String>,
        /// Only items created on/before.
        #[arg(long)]
        until: Option<String>,
        /// Only items updated on/after — independent of --since.
        #[arg(long = "since-updated")]
        since_updated: Option<String>,
        /// Only items updated on/before.
        #[arg(long = "until-updated")]
        until_updated: Option<String>,
        #[arg(long)]
        include_deleted: bool,
        /// (archive) full revision history.
        #[arg(long)]
        include_revisions: bool,
        /// Omit verbatim raw payloads.
        #[arg(long)]
        no_raw: bool,
        /// (wiki) 'topic' for hub pages, 'item' for one page per item.
        #[arg(long = "wiki-grouping", default_value = "topic")]
        wiki_grouping: String,
        /// Encrypt the output with a passphrase (scrypt + AES-256-GCM).
        #[arg(long)]
        encrypt: bool,
        /// Env var (or .env key) holding the passphrase.
        #[arg(long = "passphrase-env")]
        passphrase_env: Option<String>,
    },
    /// Incrementally export one Markdown note per item into a directory.
    #[command(name = "export-notes")]
    ExportNotes {
        /// Directory to write one Markdown note per item into.
        #[arg(long = "out-dir", short = 'd')]
        out_dir: PathBuf,
        /// Filter by source name (repeatable).
        #[arg(long = "source")]
        source: Vec<String>,
        /// Filter by item kind (repeatable).
        #[arg(long = "type")]
        item_type: Vec<String>,
        /// Only items created on/after — overrides the incremental state file.
        #[arg(long)]
        since: Option<String>,
        /// Ignore the incremental state file; consider every live item.
        #[arg(long)]
        full: bool,
    },
    /// Show each source's resolved export profile.
    #[command(name = "export-profiles")]
    ExportProfiles {
        /// Machine-readable output.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Export the wiki format's pages loose into a directory.
    #[command(name = "export-wiki")]
    ExportWiki {
        /// Directory to write loose wiki pages into.
        #[arg(long = "out-dir", short = 'd')]
        out_dir: PathBuf,
        /// 'topic' for hub pages, 'item' for one page per item.
        #[arg(long, default_value = "topic")]
        grouping: String,
        /// Filter by source name (repeatable).
        #[arg(long = "source")]
        source: Vec<String>,
        /// Filter by item kind (repeatable).
        #[arg(long = "type")]
        item_type: Vec<String>,
        /// Only items created on/after.
        #[arg(long)]
        since: Option<String>,
    },
    /// Check database integrity and per-source state, or an archive's checksums.
    Verify {
        /// Only check this source (default: every source).
        source: Option<String>,
        /// Verify an exported archive bundle's checksums instead of the DB.
        #[arg(long)]
        archive: Option<PathBuf>,
    },
    /// Replay an exported backup into the database.
    Restore {
        /// An archive .zip (`dbs export --format archive`) or an .ndjson
        /// export written with raw payloads.
        path: PathBuf,
        /// Parse and validate the bundle; write nothing.
        #[arg(long = "dry-run")]
        dry_run: bool,
        /// Machine-readable output.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Decrypt a `dbs export --encrypt`-produced bundle.
    Decrypt {
        /// A file written by `dbs export --encrypt`.
        src: PathBuf,
        /// Destination (default: SRC minus its .enc suffix, else SRC + .plain).
        #[arg(long = "out", short = 'o')]
        out: Option<PathBuf>,
        /// Env var (or .env key) holding the passphrase.
        #[arg(long = "passphrase-env")]
        passphrase_env: Option<String>,
    },
    /// Run environment/dependency health checks.
    Doctor {
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Update the bundled yt-dlp build.
    #[command(name = "update-ytdlp")]
    UpdateYtdlp {
        /// Print the command; run nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Run scheduled maintenance (VACUUM, revision pruning, ...).
    Maintain {
        /// Rebuild the database file to reclaim free pages.
        #[arg(long)]
        vacuum: bool,
        /// Also write a consistent single-file snapshot safe to copy
        /// off-machine (refuses an existing path).
        #[arg(long)]
        snapshot: Option<PathBuf>,
        /// Machine-readable output.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Print a cron/systemd (or Task Scheduler) snippet for unattended runs.
    Schedule {
        /// cron preset: daily|hourly.
        #[arg(long, default_value = "daily")]
        interval: String,
    },
    /// Run the optional local web UI.
    Serve {
        /// Bind address.
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Port to listen on.
        #[arg(long, short = 'p', default_value_t = 8000)]
        port: u16,
        /// In-UI setup actions (install connector deps, browser login
        /// capture). On by default for local use; pass --no-setup to
        /// disable.
        #[arg(long, default_value_t = true, conflicts_with = "no_setup")]
        allow_setup: bool,
        /// Disable in-UI setup actions.
        #[arg(long)]
        no_setup: bool,
        /// Require this bearer token on every API call. Mandatory when
        /// binding to a non-localhost address. Visible in `ps` when
        /// passed here: prefer $DBS_TOKEN or --token-file.
        #[arg(long, env = "DBS_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Read the bearer token from this file (first line, trimmed).
        #[arg(long, conflicts_with = "token")]
        token_file: Option<PathBuf>,
        /// The origin browsers use when a TLS-terminating reverse proxy
        /// fronts this server, e.g. https://dbs.example.com. Cookie-
        /// authenticated writes must come from exactly this origin and
        /// the session cookie is `Secure` iff it is https. Forwarded
        /// headers are never trusted. Unset: direct plain-HTTP access.
        #[arg(long)]
        public_origin: Option<dbs_web::Origin>,
        /// Allow binding a non-loopback address, where the token travels
        /// in plain HTTP. Prefer binding 127.0.0.1 behind a TLS reverse
        /// proxy.
        #[arg(long)]
        insecure_http: bool,
        /// Run backups automatically while the server is up.
        #[arg(long, conflicts_with = "no_schedule")]
        schedule: bool,
        /// Explicitly disable automatic backups (the default).
        #[arg(long)]
        no_schedule: bool,
    },
    /// Capture a login session on this machine, for import into a
    /// headless server.
    Capture {
        /// Connector type or configured source name to capture a login for.
        target: String,
        /// Where to write the captured artifact. Defaults to
        /// ./<target>-cookies.txt / -storage_state.json / -session.zip
        /// depending on the capture kind.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
    },
    /// Print the installed version.
    Version,
    /// Manage configured sources.
    #[command(subcommand)]
    Sources(SourcesCommand),
    /// Inspect available connectors.
    #[command(subcommand)]
    Connectors(ConnectorsCommand),
    /// Ad-hoc research pipelines (not backups).
    #[cfg(feature = "research")]
    #[command(subcommand)]
    Research(research::Command),
}

#[derive(Subcommand)]
enum SourcesCommand {
    /// List configured sources.
    List {
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
    },
    /// Add a source to the config (validated against the connector's schema).
    Add {
        name: String,
        #[arg(long = "type", short = 't')]
        type_: String,
        /// Option as key=value (repeatable).
        #[arg(long = "set")]
        set: Vec<String>,
    },
    /// Check every configured source's connector loads and validates.
    Check,
    /// Remove a source from the config.
    Remove { name: String },
    /// Enable a disabled source.
    Enable { name: String },
    /// Disable a source without removing it.
    Disable { name: String },
}

#[derive(Subcommand)]
enum ConnectorsCommand {
    /// List every discovered connector.
    List {
        /// Emit JSON.
        #[arg(long = "json")]
        json_out: bool,
        /// Show load failures.
        #[arg(long, short = 'v')]
        verbose: bool,
    },
    /// Describe one connector's config schema and capabilities.
    Describe {
        #[arg(value_name = "TYPE")]
        type_: String,
    },
}

fn main() {
    let cli = Cli::parse();
    let code = match cli.command {
        Command::Init { force } => cmd_init(&cli.config, force),
        Command::Backup {
            source,
            all_sources,
            only_due,
            parallel,
            force_full,
            reconcile,
            dry_run,
            limit,
            progress,
            no_progress,
        } => cmd_backup(
            &cli.config,
            source,
            all_sources,
            only_due,
            parallel,
            force_full,
            reconcile,
            dry_run,
            limit,
            progress,
            no_progress,
        ),
        Command::Status { source, json_out } => cmd_status(&cli.config, source, json_out),
        Command::History {
            source,
            limit,
            json_out,
        } => cmd_history(&cli.config, source, limit, json_out),
        Command::Items {
            item_id,
            source,
            item_type,
            search,
            since,
            until,
            include_deleted,
            limit,
            offset,
            json_out,
        } => cmd_items(
            &cli.config,
            item_id,
            source,
            item_type,
            search,
            since,
            until,
            include_deleted,
            limit,
            offset,
            json_out,
        ),
        Command::Stats { json_out } => cmd_stats(&cli.config, json_out),
        Command::Export {
            out,
            format,
            source,
            item_type,
            since,
            until,
            since_updated,
            until_updated,
            include_deleted,
            include_revisions,
            no_raw,
            wiki_grouping,
            encrypt,
            passphrase_env,
        } => cmd_export(
            &cli.config,
            out,
            format,
            source,
            item_type,
            since,
            until,
            since_updated,
            until_updated,
            include_deleted,
            include_revisions,
            no_raw,
            wiki_grouping,
            encrypt,
            passphrase_env,
        ),
        Command::ExportNotes {
            out_dir,
            source,
            item_type,
            since,
            full,
        } => cmd_export_notes(&cli.config, out_dir, source, item_type, since, full),
        Command::ExportProfiles { json_out } => cmd_export_profiles(&cli.config, json_out),
        Command::ExportWiki {
            out_dir,
            grouping,
            source,
            item_type,
            since,
        } => cmd_export_wiki(&cli.config, out_dir, grouping, source, item_type, since),
        Command::Decrypt {
            src,
            out,
            passphrase_env,
        } => cmd_decrypt(&cli.config, src, out, passphrase_env),
        Command::Sources(sub) => match sub {
            SourcesCommand::List { json_out } => cmd_sources_list(&cli.config, json_out),
            SourcesCommand::Add { name, type_, set } => {
                cmd_sources_add(&cli.config, name, type_, set)
            }
            SourcesCommand::Check => cmd_sources_check(&cli.config),
            SourcesCommand::Remove { name } => cmd_sources_remove(&cli.config, name),
            SourcesCommand::Enable { name } => cmd_sources_set_enabled(&cli.config, name, true),
            SourcesCommand::Disable { name } => cmd_sources_set_enabled(&cli.config, name, false),
        },
        Command::Connectors(sub) => match sub {
            ConnectorsCommand::List { json_out, verbose } => {
                cmd_connectors_list(&cli.config, json_out, verbose)
            }
            ConnectorsCommand::Describe { type_ } => cmd_connectors_describe(&cli.config, type_),
        },
        Command::Verify { source, archive } => cmd_verify(&cli.config, source, archive),
        Command::Restore {
            path,
            dry_run,
            json_out,
        } => cmd_restore(&cli.config, &path, dry_run, json_out),
        Command::Doctor { json_out } => cmd_doctor(&cli.config, json_out),
        Command::UpdateYtdlp { dry_run } => cmd_update_ytdlp(dry_run),
        Command::Maintain {
            vacuum,
            snapshot,
            json_out,
        } => cmd_maintain(&cli.config, vacuum, snapshot, json_out),
        Command::Schedule { interval } => cmd_schedule(&cli.config, &interval),
        Command::Serve {
            host,
            port,
            allow_setup,
            no_setup,
            token,
            token_file,
            public_origin,
            insecure_http,
            schedule,
            no_schedule: _,
        } => cmd_serve(
            &cli.config,
            host,
            port,
            allow_setup && !no_setup,
            ServeAuth {
                token,
                token_file,
                insecure_http,
            },
            public_origin,
            schedule,
        ),
        Command::Capture { target, out } => cmd_capture(&cli.config, &target, out),
        #[cfg(feature = "research")]
        Command::Research(sub) => research::run(sub, &cli.config),
        Command::Version => cmd_version(),
    };
    std::process::exit(code);
}

/// Mirrors the reference's `init` command: writes the config template
/// (unless it exists and `--force` wasn't given) and `.env.example`
/// (never overwritten), then initializes the database by running
/// migrations against the configured path.
fn cmd_init(config_path: &Path, force: bool) -> i32 {
    let scaffold = match write_scaffolding(config_path, force) {
        Ok(r) => r,
        Err(e) => return report_config_error(&e),
    };
    if scaffold.config_written {
        println!("Wrote {}", scaffold.config_path.display());
    } else {
        println!(
            "Config already exists: {} (use --force to overwrite)",
            scaffold.config_path.display()
        );
    }
    if scaffold.env_example_written {
        println!("Wrote {}", scaffold.env_example_path.display());
    }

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
    println!(
        "Initialized database at {}",
        dbs_core::display_path(Path::new(&cfg.database_location()))
    );
    println!(
        "\nNext steps:\n\
         \x20 1. Copy .env.example to .env and fill in your tokens (e.g. RAINDROP_TOKEN).\n\
         \x20 2. Edit the config to enable/add sources.\n\
         \x20 3. Run:  dbs backup --all\n"
    );
    0
}

fn report_config_error(e: &DbsError) -> i32 {
    eprintln!("{e}");
    CONFIG_ERROR_EXIT_CODE
}

/// Builds a real [`ConnectorRegistry`] (issue #160) via [`dbs_core::build_registry`]
/// — generalized there for issue #170 so `dbs-web`'s `/api` handlers
/// build the exact same registry, not a second, drifting
/// implementation — and prints any load failure as a CLI warning (never
/// silently dropped, but never blocking discovery of the others either).
fn build_registry(cfg: &Config) -> ConnectorRegistry {
    let (registry, report) = dbs_core::build_registry(cfg);
    for failure in &report.failures {
        eprintln!(
            "warning: connector candidate {:?} failed to load: {}",
            failure.dist_name, failure.reason
        );
    }
    registry
}

/// Mirrors the reference's `version` command: `<tool> <version> (core
/// API v<N>)`. `rusty_dbs` is this port's self-identifying tool name,
/// matching the manifest `tool` field every export writes
/// (`BackupService::export_manifest_row`); the version comes from this
/// crate's own `Cargo.toml` rather than the reference's `dbs.__version__`.
fn cmd_version() -> i32 {
    println!(
        "rusty_dbs {} (core API v{CURRENT_API_VERSION})",
        env!("CARGO_PKG_VERSION")
    );
    0
}
