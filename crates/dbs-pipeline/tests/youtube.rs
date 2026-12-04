//! The YouTube source end to end (#1667, #1668) against a fake `yt-dlp`
//! script and a fake feed server: lists merged per video, captions or a
//! retryable `no_captions` skip, allowlist routing, metadata-only notes,
//! and a second run that only retries what is not settled.
//!
//! Unix only: the fake yt-dlp is a `#!/bin/sh` script, as in
//! `dbs-connector-youtube`'s own tests.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use chrono::NaiveDate;
use dbs_connector_youtube::{YouTubeConfig, YouTubeConnector};
use dbs_core::{CancelToken, ManagedHttpClient};
use dbs_pipeline::fetch::NoCopies;
use dbs_pipeline::ledger::Ledger;
use dbs_pipeline::runner::{run, Batch, Summary};
use dbs_pipeline::source::{Body, Item, Listing, Source};
use dbs_pipeline::youtube::{Allowlist, Cookies, Subscriptions, YouTubeSource, YtDlp};
use mockito::{Matcher, Server, ServerGuard};
use url::Url;

const ALLOWED: &str = "UCabcdefghijklmnopqrstuv";
const OTHER: &str = "UC0123456789012345678901";

/// Liked: liked000001, both0000001. Watch Later: both0000001,
/// nocaps00001 (no caption track). Subscribed: both channels.
const FAKE_YT_DLP: &str = r#"#!/bin/sh
all="$*"
echo "$all" >> "$(dirname "$0")/calls.log"
dir=""; prev=""
for a in "$@"; do
  [ "$prev" = "--paths" ] && dir="$a"
  prev="$a"
done
id=$(echo "$all" | sed -n 's/.*watch?v=\([A-Za-z0-9_-]*\).*/\1/p')
case "$all" in
  *--flat-playlist*)
    case "$all" in
      *list=LL*) echo '{"title":"Liked","entries":[{"id":"liked000001","title":"L"},{"id":"both0000001","title":"B"},{"id":"bad"}]}' ;;
      *list=WL*) echo '{"title":"Watch Later","entries":[{"id":"both0000001","title":"B"},{"id":"nocaps00001","title":"N"}]}' ;;
      *feed/channels*) echo '{"title":"Channels","entries":[{"id":"UC0123456789012345678901","title":"Other"},{"id":"@handle"}]}' ;;
      *) echo "unknown list" >&2; exit 1 ;;
    esac ;;
  *--write-subs*|*--write-auto-subs*)
    echo '{"events":[{"tStartMs":0,"segs":[{"utf8":"captions for '"$id"'"}]}]}' > "$dir/$id.en.json3" ;;
  *--dump-single-json*)
    case "$id" in
      nocaps00001) echo '{"id":"nocaps00001","title":"Silent","channel":"Ops Talks","channel_id":"UCabcdefghijklmnopqrstuv","language":"en"}' ;;
      *) echo '{"id":"'"$id"'","title":"Video '"$id"'","channel":"Ops Talks","channel_id":"UCabcdefghijklmnopqrstuv","upload_date":"20261120","duration":60,"language":"en","automatic_captions":{"en-orig":[],"de":[]}}' ;;
    esac ;;
  *) echo "unexpected call" >&2; exit 1 ;;
esac
"#;

const OTHER_FEED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns:yt="http://www.youtube.com/xml/schemas/2015" xmlns:media="http://search.yahoo.com/mrss/" xmlns="http://www.w3.org/2005/Atom">
 <entry>
  <yt:videoId>meta0000001</yt:videoId>
  <yt:channelId>UC0123456789012345678901</yt:channelId>
  <title>Not allowlisted</title>
  <author><name>Other</name></author>
  <published>2026-12-01T09:00:00+00:00</published>
  <media:group><media:description>Metadata only.</media:description></media:group>
 </entry>
 <entry>
  <yt:videoId>both0000001</yt:videoId>
  <yt:channelId>UC0123456789012345678901</yt:channelId>
  <title>Also liked</title>
  <published>2026-11-30T09:00:00+00:00</published>
 </entry>
</feed>"#;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("dbs-pipeline-yt-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(path.join("bin")).expect("temp dir");
        let script = path.join("bin/yt-dlp");
        fs::write(&script, FAKE_YT_DLP).expect("script");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod");
        Dir(path)
    }

    fn bin(&self) -> String {
        self.0.join("bin/yt-dlp").to_string_lossy().into_owned()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.0.join("bin/calls.log")).unwrap_or_default()
    }

    fn clear_calls(&self) {
        let _ = fs::remove_file(self.0.join("bin/calls.log"));
    }

    fn ledger(&self) -> PathBuf {
        self.0.join("raw/youtube/ledger.jsonl")
    }

    fn note(&self, id: &str) -> String {
        let path = self.0.join(format!("raw/youtube/{id}.md"));
        fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn clipped() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 2).expect("date")
}

fn source<'a>(dir: &Dir, ledger: &'a Ledger) -> YouTubeSource<'a> {
    let lists = YouTubeConnector::new(YouTubeConfig::default()).with_yt_dlp_bin(dir.bin());
    let cookies = dir.0.join("cookies.txt");
    let videos = YtDlp::new(
        dir.bin(),
        Cookies::File(cookies.clone()),
        Duration::from_secs(30),
        dir.0.join("work"),
    );
    let cookie_file = Some(cookies.to_string_lossy().into_owned());
    YouTubeSource::new(lists, cookie_file, videos, ledger, clipped())
}

fn feeds(server: &ServerGuard) -> Subscriptions {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");
    Subscriptions {
        allowlist: Allowlist::parse(&format!("{ALLOWED} # Ops Talks\n")).expect("allowlist"),
        feeds: ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(1),
        feed_base: Url::parse(&server.url()).expect("url"),
    }
}

fn serve_feed(server: &mut ServerGuard, channel: &str, body: &str) {
    server
        .mock("GET", "/feeds/videos.xml")
        .match_query(Matcher::UrlEncoded("channel_id".into(), channel.into()))
        .with_body(body)
        .create();
}

fn summary(listing: &Listing) -> Vec<(String, &'static str)> {
    listing
        .items
        .iter()
        .map(|i| {
            let body = match &i.body {
                Body::Document(_) => "document",
                Body::Incomplete { reason, .. } if reason == "no_captions" => "no_captions",
                Body::Incomplete { reason, .. } if reason == "metadata_only" => "metadata_only",
                _ => "other",
            };
            (i.key.id().to_string(), body)
        })
        .collect()
}

fn write(dir: &Dir, items: Vec<Item>) -> Summary {
    let (ledger, _) = Ledger::open(&dir.ledger()).expect("ledger");
    let batch = Batch {
        out_dir: dir.0.join("raw"),
        clipped: clipped(),
        concurrency: 2,
        wayback_base: Url::parse("http://127.0.0.1:9/").expect("url"),
        x_oembed_base: Url::parse("http://127.0.0.1:9/").expect("url"),
    };
    let pages = || -> Result<ManagedHttpClient, String> {
        Ok(ManagedHttpClient::new(reqwest::blocking::Client::new()))
    };
    run(
        items,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch,
        &CancelToken::new(),
    )
    .expect("run")
}

fn reload(dir: &Dir) -> Ledger {
    Ledger::read_only(&dir.ledger()).expect("ledger").0
}

fn calls_for(calls: &str, id: &str) -> usize {
    calls
        .lines()
        .filter(|l| l.contains(&format!("watch?v={id}")))
        .count()
}

#[test]
fn liked_and_watch_later_become_one_note_per_video() {
    let dir = Dir::new("lists");
    let ledger = reload(&dir);
    let listing = source(&dir, &ledger).newest(10).expect("listing");
    assert_eq!(
        summary(&listing),
        [
            ("liked000001".to_string(), "document"),
            ("both0000001".to_string(), "document"),
            ("nocaps00001".to_string(), "no_captions"),
        ]
    );
    assert_eq!(listing.rejected.len(), 1, "{:?}", listing.rejected);
    assert!(listing.rejected[0]
        .reason
        .contains("invalid video id \"bad\""));

    let calls = dir.calls();
    assert!(
        calls.contains("--write-auto-subs --sub-langs en-orig --sub-format json3"),
        "{calls}"
    );
    assert!(calls.contains("--cookies"), "{calls}");
    assert_eq!(
        calls_for(&calls, "nocaps00001"),
        1,
        "no caption download without a track"
    );

    let done = write(&dir, listing.items);
    assert_eq!((done.done, done.skipped), (2, 1));
    let both = dir.note("both0000001");
    assert!(
        both.contains("lists:\n  - \"liked\"\n  - \"watch-later\"\n"),
        "{both}"
    );
    assert!(both.contains("transcript: auto\nlanguage: en\n"), "{both}");
    assert!(both.contains("[00:00](https://youtu.be/both0000001?t=0) captions for both0000001"));
    let silent = dir.note("nocaps00001");
    assert!(silent.contains("transcript: none\n"), "{silent}");
    let ledger_text = fs::read_to_string(dir.ledger()).expect("ledger");
    assert!(ledger_text.contains(r#""key":"youtube/nocaps00001","status":"skipped""#));
    assert!(
        ledger_text.contains(r#""reason":"no_captions","incomplete":true"#),
        "{ledger_text}"
    );

    // The next run retries only the video without captions.
    dir.clear_calls();
    let ledger = reload(&dir);
    let again = source(&dir, &ledger).newest(10).expect("listing");
    assert_eq!(
        summary(&again),
        [("nocaps00001".to_string(), "no_captions")]
    );
    let calls = dir.calls();
    assert_eq!(calls_for(&calls, "liked000001"), 0, "{calls}");
    assert_eq!(calls_for(&calls, "both0000001"), 0, "{calls}");
}

#[test]
fn subscriptions_route_by_allowlist_and_dedupe_against_saved_lists() {
    let dir = Dir::new("subs");
    let mut server = Server::new();
    let allowed_feed = include_str!("fixtures/channel_feed.xml");
    serve_feed(&mut server, ALLOWED, allowed_feed);
    serve_feed(&mut server, OTHER, OTHER_FEED);
    let ledger = reload(&dir);
    let listing = source(&dir, &ledger)
        .with_subscriptions(feeds(&server))
        .newest(10)
        .expect("listing");
    assert_eq!(
        summary(&listing),
        [
            ("liked000001".to_string(), "document"),
            ("both0000001".to_string(), "document"),
            ("nocaps00001".to_string(), "no_captions"),
            ("sub0000new1".to_string(), "document"),
            ("meta0000001".to_string(), "metadata_only"),
        ]
    );
    let reasons: Vec<&str> = listing.rejected.iter().map(|r| r.reason.as_str()).collect();
    assert!(
        reasons.iter().any(|r| r.contains("\"yt:video:broken\"")),
        "{reasons:?}"
    );
    let calls = dir.calls();
    assert_eq!(
        calls_for(&calls, "meta0000001"),
        0,
        "metadata-only needs no yt-dlp"
    );
    assert_eq!(
        calls_for(&calls, "sub0000new1"),
        2,
        "allowlisted: info and captions"
    );

    let done = write(&dir, listing.items);
    assert_eq!((done.done, done.skipped), (3, 2));
    let liked = dir.note("liked000001");
    assert!(
        liked.contains("lists:\n  - \"liked\"\n  - \"subscriptions\"\n"),
        "{liked}"
    );
    let both = dir.note("both0000001");
    assert!(
        both.contains("  - \"watch-later\"\n  - \"subscriptions\"\n"),
        "{both}"
    );
    let meta = dir.note("meta0000001");
    assert!(meta.contains("lists:\n  - \"subscriptions\"\n"), "{meta}");
    assert!(
        meta.contains("transcript: none\nlanguage:\ndistill: false\n"),
        "{meta}"
    );
    assert!(meta.contains("published: 2026-12-01\n"), "{meta}");
    assert!(
        meta.ends_with("## Description\n\nMetadata only.\n"),
        "{meta}"
    );

    // A metadata-only note is written once; it is not polled again.
    dir.clear_calls();
    let ledger = reload(&dir);
    let again = source(&dir, &ledger)
        .with_subscriptions(feeds(&server))
        .newest(10)
        .expect("listing");
    assert_eq!(
        summary(&again),
        [("nocaps00001".to_string(), "no_captions")]
    );
}

#[test]
fn a_metadata_only_video_gets_its_transcript_once_liked() {
    let dir = Dir::new("upgrade");
    let mut server = Server::new();
    let liked_later = OTHER_FEED.replace("meta0000001", "liked000001");
    serve_feed(
        &mut server,
        ALLOWED,
        "<feed xmlns=\"http://www.w3.org/2005/Atom\"/>",
    );
    serve_feed(&mut server, OTHER, &liked_later);
    // Written earlier from the feed alone, as metadata only.
    let line = r#"{"key":"youtube/liked000001","status":"skipped","content_hash":"x","at":"2026-12-01T08:00:00Z","reason":"metadata_only","incomplete":true}"#;
    fs::create_dir_all(dir.ledger().parent().expect("dir")).expect("dir");
    fs::write(dir.ledger(), format!("{line}\n")).expect("seed ledger");

    let ledger = reload(&dir);
    let listing = source(&dir, &ledger)
        .with_subscriptions(feeds(&server))
        .newest(10)
        .expect("listing");
    let found = summary(&listing);
    assert_eq!(found[0], ("liked000001".to_string(), "document"));
}

#[test]
fn by_ids_validates_and_skips_settled_videos() {
    let dir = Dir::new("ids");
    let ledger = reload(&dir);
    let listing = source(&dir, &ledger)
        .by_ids(&["liked000001".to_string(), "nope".to_string()])
        .expect("listing");
    assert_eq!(summary(&listing), [("liked000001".to_string(), "document")]);
    assert_eq!(listing.rejected[0].reason, "invalid video id \"nope\"");
    write(&dir, listing.items);
    let ledger = reload(&dir);
    let again = source(&dir, &ledger)
        .by_ids(&["liked000001".to_string()])
        .expect("listing");
    assert!(again.items.is_empty());
}

#[test]
fn a_failing_list_fails_the_listing() {
    let dir = Dir::new("fail");
    let failing = FAKE_YT_DLP.replace(
        "*list=LL*) echo",
        "*list=LL*) echo 'cookies expired' >&2; exit 1; echo",
    );
    fs::write(dir.0.join("bin/yt-dlp"), failing).expect("script");
    let ledger = reload(&dir);
    let err = source(&dir, &ledger).newest(10).unwrap_err();
    assert!(err.to_string().contains("youtube liked"), "{err}");
    assert!(err.to_string().contains("cookies expired"), "{err}");
}
