//! Per-video yt-dlp calls: the full metadata of one video, and one
//! caption track as json3. Choosing the track ([`choose_track`]) and
//! mapping the metadata ([`video_from_info`]) are pure.
//!
//! Lists (Liked, Watch Later, subscribed channels) come from
//! `dbs-connector-youtube`'s flat extraction instead; see
//! [`super::YouTubeSource`].

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use chrono::NaiveDate;
use dbs_clip::youtube::{CaptionKind, Chapter, Video, VideoId};
use dbs_connector_support::{run_with_watchdog, spawn_retrying_busy};
use serde_json::Value;

/// How yt-dlp reaches the logged-in session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cookies {
    /// A Netscape `cookies.txt`.
    File(PathBuf),
    /// A local browser profile, as yt-dlp's `--cookies-from-browser`.
    Browser(String),
}

impl Cookies {
    fn args(&self) -> [&std::ffi::OsStr; 2] {
        match self {
            Cookies::File(path) => ["--cookies".as_ref(), path.as_os_str()],
            Cookies::Browser(name) => ["--cookies-from-browser".as_ref(), name.as_ref()],
        }
    }
}

/// The caption track to download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Track {
    /// yt-dlp's language key, such as `en` or `en-orig`.
    pub key: String,
    /// The language written in the note.
    pub language: String,
    pub kind: CaptionKind,
}

/// Runs the `yt-dlp` binary for one video at a time.
#[derive(Debug, Clone)]
pub struct YtDlp {
    bin: String,
    /// `None` runs yt-dlp signed out: enough for a public video.
    cookies: Option<Cookies>,
    timeout: Duration,
    /// Where caption files land before they are read; one folder per call.
    work_dir: PathBuf,
}

impl YtDlp {
    /// `work_dir` is created on demand and holds only transient files.
    pub fn new(
        bin: String,
        cookies: Option<Cookies>,
        timeout: Duration,
        work_dir: PathBuf,
    ) -> Self {
        YtDlp {
            bin,
            cookies,
            timeout,
            work_dir,
        }
    }

    /// The video's full metadata (`--dump-single-json`, no download).
    ///
    /// # Errors
    /// yt-dlp failed (a private or removed video, a login wall) or printed
    /// something other than JSON.
    pub fn info(&self, id: &VideoId) -> Result<Value, String> {
        let stdout = self.run(id, &["--dump-single-json"], &format!("youtube info {id}"))?;
        serde_json::from_str(stdout.trim()).map_err(|e| format!("invalid JSON from yt-dlp: {e}"))
    }

    /// One caption track as json3 text.
    ///
    /// # Errors
    /// yt-dlp failed (a 429 on the track, say) or wrote no caption file.
    pub fn captions(&self, id: &VideoId, track: &Track) -> Result<String, String> {
        let dir = self.work_dir.join(id.as_str());
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let write = match track.kind {
            CaptionKind::Manual => "--write-subs",
            CaptionKind::Auto => "--write-auto-subs",
        };
        let dir_arg = dir.to_string_lossy().to_string();
        let args = [
            write,
            "--sub-langs",
            &track.key,
            "--sub-format",
            "json3",
            "--paths",
            &dir_arg,
            "--output",
            "%(id)s.%(ext)s",
        ];
        let read = self
            .run(id, &args, &format!("youtube captions {id}"))
            .and_then(|_| read_json3(&dir));
        let _ = std::fs::remove_dir_all(&dir);
        read
    }

    fn run(&self, id: &VideoId, extra: &[&str], description: &str) -> Result<String, String> {
        let mut cmd = Command::new(&self.bin);
        cmd.args([
            "--quiet",
            "--no-warnings",
            "--skip-download",
            "--socket-timeout",
            "30",
        ])
        .args(extra)
        .args(self.cookies.iter().flat_map(Cookies::args))
        .arg("--")
        .arg(id.watch_url())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        let child = spawn_retrying_busy(&mut cmd).map_err(|e| format!("cannot run yt-dlp: {e}"))?;
        let output = run_with_watchdog(
            move || child.wait_with_output(),
            self.timeout,
            description,
            None,
        )
        .map_err(|e| e.to_string())?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(format!(
                "yt-dlp exited with {}: {}",
                output.status,
                stderr.trim()
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

/// The one `.json3` file yt-dlp wrote into `dir`.
fn read_json3(dir: &Path) -> Result<String, String> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let file = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "json3"))
        .ok_or_else(|| "yt-dlp wrote no caption file".to_string())?;
    std::fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))
}

/// The best caption track in the video's own language: a manual track,
/// else the original-language auto track (`<lang>-orig`, or `<lang>`
/// when YouTube lists no `-orig`). Translated auto tracks are never
/// chosen, and with no known language there is nothing to choose.
pub fn choose_track(info: &Value) -> Option<Track> {
    let auto = track_keys(info, "automatic_captions");
    let language = info
        .get("language")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            auto.iter()
                .find_map(|k| k.strip_suffix("-orig").map(str::to_string))
        })?;
    let manual = track_keys(info, "subtitles");
    if let Some(key) = matching(&manual, &language) {
        return Some(Track {
            language: key.clone(),
            key,
            kind: CaptionKind::Manual,
        });
    }
    let original = format!("{language}-orig");
    let key = auto
        .iter()
        .find(|k| **k == original)
        .or_else(|| auto.iter().find(|k| **k == language))?;
    Some(Track {
        key: key.clone(),
        language,
        kind: CaptionKind::Auto,
    })
}

/// The language keys of one of yt-dlp's track maps, live chat left out.
fn track_keys(info: &Value, field: &str) -> Vec<String> {
    info.get(field)
        .and_then(Value::as_object)
        .map(|m| m.keys().filter(|k| *k != "live_chat").cloned().collect())
        .unwrap_or_default()
}

/// `language` itself, else a regional form of it (`en-GB` for `en`, or
/// `en` for `en-US`).
fn matching(keys: &[String], language: &str) -> Option<String> {
    let primary = |k: &str| k.split('-').next().unwrap_or(k).to_ascii_lowercase();
    keys.iter()
        .find(|k| *k == language)
        .or_else(|| keys.iter().find(|k| primary(k) == primary(language)))
        .cloned()
}

/// The note's view of a full yt-dlp entry, through `dbs-research`'s
/// [`VideoMeta`](dbs_research::models::VideoMeta) mapping plus the
/// fields only a note needs. `None` when the entry has no valid id.
pub fn video_from_info(info: &Value, lists: Vec<String>) -> Option<Video> {
    let meta = dbs_research::youtube_search::video_meta(info)?;
    let str_field = |key: &str| {
        info.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    Some(Video {
        id: VideoId::parse(&meta.id)?,
        title: meta.title,
        channel: meta.channel.unwrap_or_default(),
        channel_id: str_field("channel_id"),
        published: meta
            .upload_date
            .and_then(|d| NaiveDate::parse_from_str(&d, "%Y%m%d").ok()),
        duration_seconds: meta.duration_seconds.and_then(|d| u64::try_from(d).ok()),
        lists,
        chapters: chapters(info),
        description: str_field("description"),
    })
}

fn chapters(info: &Value) -> Vec<Chapter> {
    let Some(list) = info.get("chapters").and_then(Value::as_array) else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|c| {
            let start = c.get("start_time")?.as_f64().filter(|s| *s >= 0.0)?;
            let title = c.get("title")?.as_str()?.trim();
            Some(Chapter {
                start_seconds: start as u64,
                title: title.to_string(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn track(key: &str, language: &str, kind: CaptionKind) -> Option<Track> {
        Some(Track {
            key: key.to_string(),
            language: language.to_string(),
            kind,
        })
    }

    #[test]
    fn a_manual_track_in_the_videos_language_wins() {
        let info = json!({
            "language": "en",
            "subtitles": {"de": [], "en-GB": [], "live_chat": []},
            "automatic_captions": {"en-orig": [], "en": [], "fr": []}
        });
        assert_eq!(
            choose_track(&info),
            track("en-GB", "en-GB", CaptionKind::Manual)
        );
    }

    #[test]
    fn otherwise_the_original_language_auto_track() {
        let info = json!({
            "language": "en",
            "subtitles": {"de": []},
            "automatic_captions": {"de": [], "en": [], "en-orig": []}
        });
        assert_eq!(
            choose_track(&info),
            track("en-orig", "en", CaptionKind::Auto)
        );
        let no_orig = json!({"language": "en", "automatic_captions": {"de": [], "en": []}});
        assert_eq!(choose_track(&no_orig), track("en", "en", CaptionKind::Auto));
    }

    #[test]
    fn the_language_comes_from_the_orig_track_when_yt_dlp_has_none() {
        let info = json!({"language": null, "automatic_captions": {"ja-orig": [], "en": []}});
        assert_eq!(
            choose_track(&info),
            track("ja-orig", "ja", CaptionKind::Auto)
        );
    }

    #[test]
    fn translated_tracks_and_unknown_languages_are_never_chosen() {
        let translated_only = json!({"language": "en", "automatic_captions": {"de": [], "fr": []}});
        assert_eq!(choose_track(&translated_only), None);
        let unknown = json!({"subtitles": {"de": []}, "automatic_captions": {"fr": []}});
        assert_eq!(choose_track(&unknown), None);
        assert_eq!(choose_track(&json!({})), None);
    }

    #[test]
    fn maps_a_full_entry_to_a_video() {
        let info = json!({
            "id": "dQw4w9WgXcQ",
            "title": "Cron",
            "channel": "Ops Talks",
            "channel_id": "UCabcdefghijklmnopqrstuv",
            "upload_date": "20261120",
            "duration": 754,
            "description": "About cron.",
            "chapters": [
                {"start_time": 0.0, "end_time": 30.0, "title": " Intro "},
                {"start_time": 30.5, "title": "Jobs"},
                {"start_time": -1.0, "title": "bad"}
            ]
        });
        let video = video_from_info(&info, vec!["liked".to_string()]).expect("video");
        assert_eq!(video.id.as_str(), "dQw4w9WgXcQ");
        assert_eq!(video.published, NaiveDate::from_ymd_opt(2026, 11, 20));
        assert_eq!(video.duration_seconds, Some(754));
        assert_eq!(video.channel_id, "UCabcdefghijklmnopqrstuv");
        let chapters: Vec<(u64, &str)> = video
            .chapters
            .iter()
            .map(|c| (c.start_seconds, c.title.as_str()))
            .collect();
        assert_eq!(chapters, [(0, "Intro"), (30, "Jobs")]);
        assert!(video_from_info(&json!({"id": "short"}), vec![]).is_none());
    }
}
