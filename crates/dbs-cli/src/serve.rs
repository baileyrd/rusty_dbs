//! `dbs serve` command handlers.

use super::*;

/// `true` for a host that only ever accepts connections from this
/// machine. Mirrors the reference's `is_local` check exactly,
/// including its treatment of an empty host string as local.
pub(super) fn is_local_host(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "::1" | "")
}

/// Mirrors the reference's `serve` command's flag parsing and its
/// security-relevant validation (an unauthenticated API must not bind
/// off-localhost), then loads `config_path` — same as every other
/// `cmd_*` function — and hands it to [`dbs_web::serve`] via
/// [`dbs_web::ServeOptions`] (issue #170) so the `/api` layer has real
/// `Config`/`Storage` access instead of running against nothing.
/// `dbs serve`'s auth-related flags.
pub(super) struct ServeAuth {
    pub(super) token: Option<String>,
    pub(super) token_file: Option<PathBuf>,
    pub(super) insecure_http: bool,
}

/// The effective token (flag/env, or the first line of `--token-file`),
/// refusing an empty one.
pub(super) fn resolve_token(auth: &ServeAuth) -> Result<Option<String>, String> {
    let token = match &auth.token_file {
        Some(path) => {
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read --token-file {}: {e}", path.display()))?;
            Some(raw.lines().next().unwrap_or("").trim().to_string())
        }
        None => auth.token.clone(),
    };
    match token {
        Some(t) if t.is_empty() => Err("the token is empty".to_string()),
        t => Ok(t),
    }
}

/// Refuses a non-loopback bind without a token, or with one but no
/// explicit `--insecure-http` (the server speaks plain HTTP only).
pub(super) fn check_bind(
    host: &str,
    token: Option<&str>,
    insecure_http: bool,
) -> Result<(), String> {
    if is_local_host(host) {
        return Ok(());
    }
    if token.is_none() {
        return Err(format!(
            "Refusing to bind to {host} without a token: the API is otherwise unauthenticated \
             (it can read your backups and write secrets).\nBind to 127.0.0.1 (the default), or \
             set $DBS_TOKEN / --token-file."
        ));
    }
    if !insecure_http {
        return Err(format!(
            "Refusing to bind to {host}: the server speaks plain HTTP, so the token and your \
             data would cross the network in the clear.\nBind 127.0.0.1 behind a TLS reverse \
             proxy, or pass --insecure-http to accept that risk."
        ));
    }
    Ok(())
}

pub(super) fn cmd_serve(
    config_path: &Path,
    host: String,
    port: u16,
    allow_setup: bool,
    auth: ServeAuth,
    public_origin: Option<dbs_web::Origin>,
    schedule: bool,
) -> i32 {
    let token = match resolve_token(&auth) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("dbs serve: {e}");
            return CONFIG_ERROR_EXIT_CODE;
        }
    };
    if let Err(e) = check_bind(&host, token.as_deref(), auth.insecure_http) {
        eprintln!("{e}");
        return CONFIG_ERROR_EXIT_CODE;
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
    drop(storage);

    eprintln!("Serving rusty_dbs UI at http://{host}:{port}  (press Ctrl+C to stop)");
    if schedule {
        eprintln!(
            "  (scheduler on: checks every 60s for due sources and backs them up \
             automatically)"
        );
    }
    if !allow_setup {
        eprintln!("  (--no-setup noted: in-UI setup routes will refuse to run)");
    }
    if token.is_some() {
        eprintln!("  (token auth required on every /api request)");
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("dbs serve: failed to start the async runtime: {e}");
            return CONFIG_ERROR_EXIT_CODE;
        }
    };
    let opts = dbs_web::ServeOptions {
        config: cfg,
        allow_setup,
        schedule,
        public_origin,
    };
    match rt.block_on(dbs_web::serve(&host, port, token, opts)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("dbs serve: {e}");
            CONFIG_ERROR_EXIT_CODE
        }
    }
}

/// Mirrors the reference's `capture` command's target resolution and
/// default-output-path selection. Opening a real browser and driving an
/// interactive login is out of scope for this issue — see
/// gap-analysis.md's Connectors cluster rows — so once the target and
/// capture kind resolve, this reports plainly instead of pretending to
/// capture anything.
pub(super) fn cmd_capture(config_path: &Path, target: &str, out: Option<PathBuf>) -> i32 {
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

    let (rc, spec) = match service.resolve_capture_target(target) {
        Ok(v) => v,
        Err(e) => return report_config_error(&e),
    };

    let default_out = match spec.kind.as_str() {
        "browser_session" => format!("./{target}-session.zip"),
        "browser_cookies" => format!("./{target}-cookies.txt"),
        "browser_storage_state" => format!("./{target}-storage_state.json"),
        other => {
            eprintln!("Unsupported capture kind: {other:?}");
            return CONFIG_ERROR_EXIT_CODE;
        }
    };
    let out_path = out.unwrap_or_else(|| PathBuf::from(default_out));

    eprintln!("Capturing a {} login for {:?}.", rc.type_, target);
    match capture_to_file(&spec, &out_path) {
        Ok(()) => {
            println!(
                "Saved {}. Import it on the server: Sources \u{2192} {target} \u{2192} Import\u{2026}",
                out_path.display()
            );
            0
        }
        Err(e) => {
            eprintln!("dbs capture: {e}");
            STUB_EXIT_CODE
        }
    }
}

/// Runs the browser login for `spec` and writes the artifact the
/// server's Import takes to `out`. A `browser_session` profile is
/// captured into a temporary directory and zipped, since a profile is a
/// directory and an upload is one file.
pub(super) fn capture_to_file(spec: &dbs_core::AuthCapture, out: &Path) -> Result<(), String> {
    let progress = |line: String| eprintln!("{line}");
    if spec.kind != "browser_session" {
        return dbs_web::setup::capture_login(spec, out, &progress);
    }
    let profile = std::env::temp_dir().join(format!("dbs-capture-profile-{}", std::process::id()));
    let result = dbs_web::setup::capture_login(spec, &profile, &progress)
        .and_then(|()| dbs_web::setup::zip_dir(&profile, out));
    std::fs::remove_dir_all(&profile).ok();
    result
}

#[cfg(test)]
mod serve_tests {
    use super::*;

    #[test]
    fn is_local_host_accepts_loopback_names_and_the_empty_string() {
        for host in ["127.0.0.1", "localhost", "::1", ""] {
            assert!(is_local_host(host), "{host:?} should be local");
        }
    }

    #[test]
    fn is_local_host_rejects_everything_else() {
        for host in ["0.0.0.0", "192.168.1.5", "example.com", "10.0.0.1"] {
            assert!(!is_local_host(host), "{host:?} should not be local");
        }
    }

    #[test]
    fn check_bind_requires_a_token_and_insecure_http_off_loopback() {
        assert!(check_bind("127.0.0.1", None, false).is_ok());
        assert!(check_bind("0.0.0.0", None, true).is_err());
        assert!(check_bind("0.0.0.0", Some("t"), false).is_err());
        assert!(check_bind("0.0.0.0", Some("t"), true).is_ok());
    }

    #[test]
    fn resolve_token_reads_the_first_line_of_a_file_and_rejects_empty() {
        let dir = std::env::temp_dir().join(format!("dbs-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("t");
        let auth = |token: Option<&str>, f: bool| ServeAuth {
            token: token.map(str::to_string),
            token_file: f.then(|| file.clone()),
            insecure_http: false,
        };
        std::fs::write(&file, "secret\nignored\n").unwrap();
        assert_eq!(resolve_token(&auth(None, true)), Ok(Some("secret".into())));
        std::fs::write(&file, "\n").unwrap();
        assert!(resolve_token(&auth(None, true)).is_err());
        assert!(resolve_token(&auth(Some(""), false)).is_err());
        assert_eq!(resolve_token(&auth(None, false)), Ok(None));
        assert!(resolve_token(&ServeAuth {
            token_file: Some(dir.join("missing")),
            ..auth(None, false)
        })
        .is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
