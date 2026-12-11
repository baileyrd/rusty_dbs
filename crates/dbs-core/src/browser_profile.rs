//! Reads whether a saved Chromium profile still holds a site's login cookie.
//!
//! A profile directory that merely exists proves nothing: a sign-in that
//! was blocked or never finished still leaves tracking cookies behind. The
//! login cookie's *name* and expiry sit unencrypted in the profile's
//! `Cookies` database; its value is never read.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};

/// Seconds between the Windows epoch Chromium timestamps use (1601) and Unix's.
const WINDOWS_TO_UNIX_SECS: u64 = 11_644_473_600;

/// What a profile holds for one login cookie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginCookie {
    /// Present and not yet expired.
    Live,
    /// Present, but every copy has expired.
    Expired,
    /// No persistent copy: absent, or a browser-session cookie that
    /// Chromium drops when it restarts.
    Missing,
    /// The profile's cookie store could not be read.
    Unreadable,
}

/// Where Chromium keeps the cookie database inside a profile directory.
fn cookie_db(profile: &Path) -> Option<PathBuf> {
    ["Default/Network/Cookies", "Default/Cookies"]
        .iter()
        .map(|rel| profile.join(rel))
        .find(|p| p.is_file())
}

/// Whether the profile at `profile` holds a live cookie named `name` at `now`
/// (Unix seconds). Opens the database read-only and reads no cookie value.
pub fn login_cookie(profile: &Path, name: &str, now: u64) -> LoginCookie {
    let Some(db) = cookie_db(profile) else {
        return LoginCookie::Missing;
    };
    let Ok(conn) = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return LoginCookie::Unreadable;
    };
    let latest: rusqlite::Result<Option<i64>> = conn.query_row(
        "SELECT MAX(expires_utc) FROM cookies WHERE name = ?1 AND expires_utc > 0",
        [name],
        |row| row.get(0),
    );
    match latest {
        Err(_) => LoginCookie::Unreadable,
        Ok(None) => LoginCookie::Missing,
        Ok(Some(micros)) => {
            let unix = (micros.max(0) as u64 / 1_000_000).saturating_sub(WINDOWS_TO_UNIX_SECS);
            if unix > now {
                LoginCookie::Live
            } else {
                LoginCookie::Expired
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_800_000_000;

    fn chromium_micros(unix: u64) -> i64 {
        ((unix + WINDOWS_TO_UNIX_SECS) * 1_000_000) as i64
    }

    /// A profile whose `Default/Network/Cookies` holds `(name, expires_utc)` rows.
    fn profile(rows: &[(&str, i64)]) -> tempfile_dir::Dir {
        let dir = tempfile_dir::Dir::new();
        let net = dir.path().join("Default/Network");
        std::fs::create_dir_all(&net).unwrap();
        let conn = Connection::open(net.join("Cookies")).unwrap();
        conn.execute(
            "CREATE TABLE cookies (name TEXT, expires_utc INTEGER, encrypted_value BLOB)",
            [],
        )
        .unwrap();
        for (name, expires) in rows {
            conn.execute(
                "INSERT INTO cookies VALUES (?1, ?2, x'00')",
                rusqlite::params![name, expires],
            )
            .unwrap();
        }
        dir
    }

    #[test]
    fn a_future_login_cookie_is_live() {
        let p = profile(&[("loid", 0), ("reddit_session", chromium_micros(NOW + 60))]);
        assert_eq!(
            login_cookie(p.path(), "reddit_session", NOW),
            LoginCookie::Live
        );
    }

    #[test]
    fn a_past_login_cookie_is_expired() {
        let p = profile(&[("reddit_session", chromium_micros(NOW - 60))]);
        assert_eq!(
            login_cookie(p.path(), "reddit_session", NOW),
            LoginCookie::Expired
        );
    }

    #[test]
    fn a_logged_out_profile_with_other_cookies_is_missing() {
        let p = profile(&[("loid", chromium_micros(NOW + 60)), ("csrf_token", 0)]);
        assert_eq!(
            login_cookie(p.path(), "reddit_session", NOW),
            LoginCookie::Missing
        );
    }

    #[test]
    fn a_browser_session_cookie_does_not_survive_a_restart() {
        let p = profile(&[("reddit_session", 0)]);
        assert_eq!(
            login_cookie(p.path(), "reddit_session", NOW),
            LoginCookie::Missing
        );
    }

    #[test]
    fn a_profile_without_a_cookie_store_is_missing() {
        let dir = tempfile_dir::Dir::new();
        assert_eq!(
            login_cookie(dir.path(), "reddit_session", NOW),
            LoginCookie::Missing
        );
    }

    #[test]
    fn a_corrupt_cookie_store_is_unreadable() {
        let dir = tempfile_dir::Dir::new();
        let net = dir.path().join("Default/Network");
        std::fs::create_dir_all(&net).unwrap();
        std::fs::write(net.join("Cookies"), b"not a database at all, just text").unwrap();
        assert_eq!(
            login_cookie(dir.path(), "reddit_session", NOW),
            LoginCookie::Unreadable
        );
    }

    /// Minimal self-cleaning temp dir (no new dev-dependency).
    mod tempfile_dir {
        use std::path::{Path, PathBuf};
        use std::sync::atomic::{AtomicU32, Ordering};

        pub struct Dir(PathBuf);

        impl Dir {
            pub fn new() -> Self {
                static N: AtomicU32 = AtomicU32::new(0);
                let p = std::env::temp_dir().join(format!(
                    "dbs-bp-{}-{}",
                    std::process::id(),
                    N.fetch_add(1, Ordering::Relaxed)
                ));
                std::fs::create_dir_all(&p).unwrap();
                Self(p)
            }
            pub fn path(&self) -> &Path {
                &self.0
            }
        }

        impl Drop for Dir {
            fn drop(&mut self) {
                std::fs::remove_dir_all(&self.0).ok();
            }
        }
    }
}
