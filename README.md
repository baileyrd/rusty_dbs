# rusty_dbs

A Rust reimplementation of
[baileyrd/Daily-Backup-System](https://github.com/baileyrd/Daily-Backup-System)
(pinned `@6cc6491`): incremental, multi-source backups into a local SQLite
database, with a CLI, an optional local web UI, and 14 connectors.

## Capabilities

- `incremental-backup`: Incremental multi-source backups into a local SQLite database
- `source-connectors`: 14 source connectors, including Reddit, YouTube and Raindrop
- `backup-cli`: Command-line interface for backup, status and item inspection
- `backup-web-ui`: Optional local web UI with source login and export

## Status

Feature parity with the pinned reference — every module in
[`gap-analysis.md`](./gap-analysis.md) is marked Done (14 connectors, CLI,
web UI, exports, plugin/config machinery from [`docs/adr/`](./docs/adr/)).
Recent changes: [`RELEASE_NOTES.md`](./RELEASE_NOTES.md); older history is in
`git log`.

## Install the `dbs` CLI

No prebuilt binaries are published yet; build from source (needs a Rust toolchain).
`dbs capture` also needs the connector for the site, which `dbs` finds on `PATH`:

```bash
cargo install --git https://github.com/baileyrd/rusty_dbs dbs-cli dbs-connector-reddit   # dbs + the Reddit connector
dbs init                    # writes dbs.toml with the sources enabled
dbs capture <source-name>   # log in on your own computer, then Import the file in the web UI
```

Swap `dbs-connector-reddit` for the connector you need (`dbs-connector-<type>`),
and enable that source in `dbs.toml` before capturing.

## Quickstart: Raindrop, Reddit, YouTube

```bash
cargo build --workspace            # dbs + the connector binaries
export PATH="$PWD/target/debug:$PATH"   # connectors are found on PATH (or set connectors_dir in dbs.toml)
cargo run -p dbs-cli -- init       # writes dbs.toml, .env.example, the DB
cp .env.example .env
```

`dbs.toml` already has an active `[sources.raindrop]` block (set
`RAINDROP_TOKEN` in `.env`; the token is under raindrop.io > Settings >
Integrations). Uncomment the `[sources.reddit]` and `[sources.youtube]` blocks
that `init` wrote next to it. Reddit needs Python 3 + Playwright for its browser
login; YouTube needs yt-dlp. Secrets never go in `dbs.toml`.

Then sign in and run:

```bash
# Reddit and YouTube need a logged-in browser session. Easiest: start the web
# UI and use Sources > <source> > Log in; the session path is written to .env.
cargo run -p dbs-cli -- serve --allow-setup
# (headless host: `dbs capture <source>` on a desktop makes a file to Import)

cargo run -p dbs-cli -- backup --all     # first run is full, later runs incremental
cargo run -p dbs-cli -- status
```

Captured sessions are credentials for your accounts: keep them out of version
control and restrict access to the directory yourself. Run
`dbs connectors describe <type>` for each source's options. Reddit's saved
listing stops at about 1,000 items.

## Getting started

```bash
# Build the backup path (core, CLI, web UI, Reddit/YouTube/Raindrop connectors)
cargo build
# ...or everything, extras included
# cargo build --workspace --all-features

# Scaffold a config + .env.example, and initialize the database
cargo run -p dbs-cli -- init

# Edit dbs.toml to enable/configure sources, put secrets in .env
# (see `dbs sources add`, or hand-edit dbs.toml — a fully commented example
# with every connector type ships from `dbs init`)

# Run a backup
cargo run -p dbs-cli -- backup --all

# Inspect what's there
cargo run -p dbs-cli -- status
cargo run -p dbs-cli -- items --limit 20

# Optional local web UI (dashboard, setup wizard, browser-login capture)
cargo run -p dbs-cli -- serve --allow-setup
```

The `dbs` binary (`crates/dbs-cli`) is a thin renderer over `dbs-core`;
every subcommand — `init`, `backup`, `status`, `history`, `items`, `stats`,
`export`/`export-notes`/`export-profiles`/`export-wiki`, `verify`,
`restore`, `decrypt`, `doctor`, `update-ytdlp`, `maintain`, `schedule`,
`serve`, `capture`, `sources`, `connectors`, `research`, `version` — is
fully wired to real behavior. Run `dbs --help` or `dbs <subcommand>
--help` for the full flag reference.

Each `dbs-connector-<type>` crate builds its own standalone executable,
discovered at runtime (not compiled into `dbs` itself — see
[ADR-0001](./docs/adr/0001-dynamic-plugin-registry.md)). `cargo build
--workspace` builds all of them alongside `dbs`; `dbs connectors list`
shows what's discoverable on `PATH`/the configured connectors directory.

## Connectors

**Default build:** Raindrop, Reddit, YouTube.

**Extras** (built with `--workspace`, or one at a time with
`cargo build -p dbs-connector-<name>`): GitHub (stars/gists), Pinboard, Readwise, Mastodon, Bluesky,
Spotify, Pocket Casts, generic Podcast (RSS/Atom + OPML), Vimeo, Udemy,
and Skool, plus the non-backup tools `dbs-pipeline` and `dbs-clip`. Each connector's config schema and
capabilities are inspectable via `dbs connectors describe <type>`; see
`dbs.toml`'s comments (written by `dbs init`) for a working example of
each.

### Cargo features

Plain `cargo build/test/clippy` covers only the workspace's
`default-members` (the backup path). Everything else is opt-in, nothing is removed:

| What | How to build |
|------|--------------|
| Extra connectors, `dbs-pipeline`, `dbs-clip` | `--workspace` or `-p <crate>` (separate binaries, so they are workspace members rather than features) |
| `dbs research` + web `/api/research` | feature `research` on `dbs-cli`/`dbs-web` (e.g. `cargo build -p dbs-cli --features research`) |
| Everything | `--workspace --all-features` (feature `extras` = all code-level extras) |

## Architecture

See [ARCHITECTURE.md](./ARCHITECTURE.md) for boundaries, key decisions, and
data flow.

![System architecture: dbs-cli and dbs-web both drive dbs-core's BackupService, which spawns each dbs-connector-<type> as its own subprocess across a stdin/stdout JSON-line boundary, classifies and upserts results into SqliteStorage, and fans out to exporters, the CLI/API, and an optional webhook.](./docs/diagrams/architecture.svg)

![Use cases: an Operator configures sources, runs and schedules backups, browses, exports, verifies/restores, and researches a topic; a Scheduler can trigger a backup on its own; only "Pull via connector" and "Research a topic" reach outside the system, to a source's API and to NotebookLM respectively.](./docs/diagrams/use-cases.svg)

## Development

```bash
cargo build --workspace --all-targets --all-features
cargo test && cargo test --workspace --all-features   # default, then everything
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all
```

CI (`.github/workflows/ci-rust.yml`) runs the same four checks on every PR.

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md).

## Security

See [SECURITY.md](./SECURITY.md) to report a vulnerability.

## License

Internal — not for external distribution
