//! `/api` helper tests.

use super::*;
use dbs_core::{Capabilities, ConnectorRegistry, Handshake, RegisteredConnector};

fn fake_rc(type_: &str, pip: &[&str], playwright: bool) -> RegisteredConnector {
    RegisteredConnector {
        type_: type_.to_string(),
        plugin_id: format!("{type_}:{type_}"),
        dist_name: type_.to_string(),
        is_builtin: true,
        command: std::path::PathBuf::from("unused"),
        args: Vec::new(),
        handshake: Handshake {
            type_: type_.to_string(),
            core_api_version: 1,
            schema_version: 1,
            capabilities: Capabilities::default(),
            secret_keys: vec![],
            item_kinds: vec!["item".to_string()],
            display_name: None,
            description: None,
            export_profile: None,
            auth_capture: None,
            volatile_fields: Vec::new(),
            pip_requirements: pip.iter().map(|s| s.to_string()).collect(),
            needs_playwright_browser: playwright,
            config_schema: Value::Null,
        },
    }
}

#[test]
fn a_token_only_connector_needs_no_install() {
    let registry = ConnectorRegistry::from_resolved([fake_rc("pinboard", &[], false)]);
    let mut row = json!({"type": "pinboard"});
    annotate_install_requirements(&mut row, &registry);
    assert_eq!(row["needs_install"], false);
    assert_eq!(row["install_requirements"], json!([]));
}

#[test]
fn pip_packages_and_playwright_are_listed_in_install_order() {
    let registry =
        ConnectorRegistry::from_resolved([fake_rc("skool", &["playwright", "yt-dlp"], true)]);
    let mut row = json!({"type": "skool"});
    annotate_install_requirements(&mut row, &registry);
    assert_eq!(row["needs_install"], true);
    assert_eq!(
        row["install_requirements"],
        json!(["playwright", "yt-dlp", "chromium (Playwright)"])
    );
}

#[test]
fn a_row_for_an_unknown_type_is_marked_as_needing_nothing() {
    let registry = ConnectorRegistry::new();
    let mut row = json!({"type": "ghost"});
    annotate_install_requirements(&mut row, &registry);
    assert_eq!(row["needs_install"], false);
}

#[test]
fn a_malformed_row_is_left_untouched() {
    let registry = ConnectorRegistry::new();
    let mut row = json!(["not", "an", "object"]);
    annotate_install_requirements(&mut row, &registry);
    assert_eq!(row, json!(["not", "an", "object"]));
}

#[cfg(unix)]
#[test]
fn concurrent_installs_of_one_capture_never_interleave() {
    let dir = std::env::temp_dir().join(format!("dbs-install-race-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("cap");
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let path = path.clone();
            std::thread::spawn(move || {
                let body =
                    format!("# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t0\tn\t{i}\n");
                install_capture(
                    "browser_cookies",
                    body.as_bytes(),
                    &path,
                    &fs_rename,
                    || Ok(()),
                )
                .unwrap();
            })
        })
        .collect();
    handles.into_iter().for_each(|h| h.join().unwrap());
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.starts_with("# Netscape HTTP Cookie File\n.a.com"));
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["cap"], "no staged or backup leftovers");
}

#[cfg(unix)]
fn install_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("dbs-install-{label}-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(unix)]
const COOKIES: &[u8] = b"# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t0\tn\tv\n";

#[cfg(unix)]
#[test]
fn a_failed_restore_keeps_the_backup_and_reports_a_recovery_error() {
    let dir = install_dir("restore-fails");
    let path = dir.join("cap");
    std::fs::write(&path, b"previous-capture").unwrap();
    // Registration fails, then the rename back from `.old` fails too.
    let rename = |from: &FsPath, to: &FsPath| {
        if from.extension().is_some_and(|e| e == "old") {
            Err(std::io::Error::other("injected"))
        } else {
            std::fs::rename(from, to)
        }
    };
    let err = install_capture("browser_cookies", COOKIES, &path, &rename, || {
        Err(ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "register failed".into(),
        ))
    })
    .unwrap_err();
    assert!(err.1.contains("cap.old"), "{}", err.1);
    assert!(err.1.contains("could not be restored"));
    assert!(
        !err.1.contains(dir.to_str().unwrap()),
        "no paths in the error"
    );
    assert_eq!(
        std::fs::read(dir.join("cap.old")).unwrap(),
        b"previous-capture"
    );
    assert!(!dir.join("cap.new").exists());
}

#[cfg(unix)]
#[test]
fn an_unresolved_backup_blocks_the_next_import_and_is_never_overwritten() {
    let dir = install_dir("blocked");
    let path = dir.join("cap");
    std::fs::write(dir.join("cap.old"), b"only-copy").unwrap();
    let err =
        install_capture("browser_cookies", COOKIES, &path, &fs_rename, || Ok(())).unwrap_err();
    assert_eq!(err.0, StatusCode::CONFLICT);
    assert!(err.1.contains("cap.old"));
    assert_eq!(std::fs::read(dir.join("cap.old")).unwrap(), b"only-copy");
    assert!(
        !path.exists() && !dir.join("cap.new").exists(),
        "nothing was staged"
    );
}

#[cfg(unix)]
#[test]
fn a_failed_swap_restores_the_previous_capture() {
    let dir = install_dir("swap-fails");
    let path = dir.join("cap");
    std::fs::write(&path, b"previous-capture").unwrap();
    let rename = |from: &FsPath, to: &FsPath| {
        if from.extension().is_some_and(|e| e == "new") {
            Err(std::io::Error::other("injected"))
        } else {
            std::fs::rename(from, to)
        }
    };
    install_capture("browser_cookies", COOKIES, &path, &rename, || Ok(())).unwrap_err();
    assert_eq!(std::fs::read(&path).unwrap(), b"previous-capture");
    let mut left: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(left, ["cap"]);
}
