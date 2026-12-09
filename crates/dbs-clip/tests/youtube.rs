#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test helpers
//! YouTube notes from json3 caption fixtures (#1667): a manual track, an
//! auto track whose lines roll over, and a video with no captions.
//!
//! The fixtures keep yt-dlp's json3 shape (window events, `aAppend`
//! line breaks, word segments with offsets), cut down by hand.

use chrono::NaiveDate;
use dbs_clip::youtube::{
    parse_json3, render, CaptionKind, Captions, Chapter, Transcript, Video, VideoId,
};
use dbs_clip::Quality;

fn fixture(name: &str) -> String {
    let path = format!(
        "{}/tests/fixtures/youtube/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

fn video(chapters: Vec<Chapter>) -> Video {
    Video {
        id: VideoId::parse("dQw4w9WgXcQ").expect("id"),
        title: "Cron: still winning".to_string(),
        channel: "Ops \"Talks\"".to_string(),
        channel_id: "UCabcdefghijklmnopqrstuv".to_string(),
        published: NaiveDate::from_ymd_opt(2026, 11, 20),
        duration_seconds: Some(3730),
        lists: vec!["liked".to_string(), "watch-later".to_string()],
        chapters,
        description: "# Links\nhttps://e.com/cron\n\n\nMore below.".to_string(),
    }
}

fn clipped() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 2).expect("date")
}

fn captions(kind: CaptionKind, file: &str) -> Transcript {
    Transcript::Captions(Captions {
        kind,
        language: "en".to_string(),
        cues: parse_json3(&fixture(file)).expect("json3"),
    })
}

#[test]
fn manual_captions_snapshot() {
    let note = render(
        &video(vec![]),
        &captions(CaptionKind::Manual, "manual.en.json3"),
        clipped(),
    );
    let expected = format!(
        "---
category: \"[[Clippings]]\"
title: \"Cron: still winning\"
source: \"https://www.youtube.com/watch?v=dQw4w9WgXcQ\"
clipped: 2026-12-02
published: 2026-11-20
source_kind: youtube
source_id: \"dQw4w9WgXcQ\"
channel: \"Ops \\\"Talks\\\"\"
channel_id: \"UCabcdefghijklmnopqrstuv\"
duration: 3730
lists:
  - \"liked\"
  - \"watch-later\"
chapters: []
transcript: manual
language: en
distill: true
content_hash: {}
quality: thin
---

## Description

\\# Links\\
https://e.com/cron

More below.

## Transcript

[00:00](https://youtu.be/dQw4w9WgXcQ?t=0) Welcome back. Today: why cron still wins. Go. Go.

[01:01](https://youtu.be/dQw4w9WgXcQ?t=61) A cron line is easy to read.

[1:02:05](https://youtu.be/dQw4w9WgXcQ?t=3725) Thanks for watching.
",
        note.content_hash
    );
    assert_eq!(note.markdown(), expected);
    assert_eq!(note.quality, Quality::Thin);
}

#[test]
fn auto_captions_collapse_rolling_lines_under_chapters() {
    let chapters = vec![
        Chapter {
            start_seconds: 0,
            title: "Intro".to_string(),
        },
        Chapter {
            start_seconds: 30,
            title: "The jobs".to_string(),
        },
    ];
    let note = render(
        &video(chapters),
        &captions(CaptionKind::Auto, "auto.en-orig.json3"),
        clipped(),
    );
    let transcript = note
        .body
        .split("## Transcript\n\n")
        .nth(1)
        .expect("section");
    assert_eq!(
        transcript,
        "### Intro

[00:00](https://youtu.be/dQw4w9WgXcQ?t=0) so today we are going to talk about cron

### The jobs

[00:30](https://youtu.be/dQw4w9WgXcQ?t=30) the first job runs nightly

[02:05](https://youtu.be/dQw4w9WgXcQ?t=125) [Music]
"
    );
    assert!(note.frontmatter.contains("transcript: auto\n"));
    assert!(note
        .frontmatter
        .contains("chapters:\n  - \"00:00 Intro\"\n  - \"00:30 The jobs\"\n"));
}

#[test]
fn no_captions_is_recorded_as_none() {
    let note = render(&video(vec![]), &Transcript::Missing, clipped());
    assert!(note
        .frontmatter
        .contains("transcript: none\nlanguage:\ndistill: true\n"));
    assert!(note
        .body
        .ends_with("## Transcript\n\n_No captions available._\n"));
}

#[test]
fn a_metadata_only_note_has_no_transcript_and_is_not_distilled() {
    let note = render(&video(vec![]), &Transcript::NotWanted, clipped());
    assert!(note
        .frontmatter
        .contains("transcript: none\nlanguage:\ndistill: false\n"));
    assert!(!note.body.contains("## Transcript"));
    assert!(note.body.starts_with("## Description\n\n"));
}

#[test]
fn the_same_video_renders_the_same_bytes() {
    let transcript = captions(CaptionKind::Manual, "manual.en.json3");
    let a = render(&video(vec![]), &transcript, clipped());
    let b = render(&video(vec![]), &transcript, clipped());
    assert_eq!(a, b);
    assert_eq!(a.content_hash.len(), 64);
}
