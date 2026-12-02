//! Near-copy detection (Mill Board #1661, decision D204): a page that
//! copies another page under a different URL, with boilerplate around it,
//! settles as a duplicate of the first, like an identical body does.
//!
//! The measure is MinHash over word 5-shingles: each body becomes a
//! [`Sketch`] of the [`HASHES`] smallest shingle hashes under as many
//! seeds, and the share of equal slots estimates the bodies' shingle
//! Jaccard. On real pages a copy (hermes-ai.net reprinting alphasignal.ai)
//! scored 0.58, and every other pair, retellings of the same news included,
//! 0.07 or less, so [`THRESHOLD`] sits between with room both ways.
//! Retellings are out of scope here: word overlap cannot tell them from
//! unrelated pages.
//!
//! A note is only compared with notes of its own source (D204 covers a
//! copy on another site within one source, such as two Raindrop links).
//! Nothing is persisted: [`SketchIndex::load`] sketches the notes already
//! under the raw root, so the ledger format is unchanged.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::Path;

use crate::source::{ItemKey, SourceKind};

/// Slots in a sketch. The estimate's standard error at J = 0.58 is about
/// 0.06, so a copy at that level clears [`THRESHOLD`] by about 3 sigma.
pub const HASHES: usize = 64;
/// Words per shingle.
pub const SHINGLE: usize = 5;
/// Estimated Jaccard at or above which two bodies are copies.
pub const THRESHOLD: f64 = 0.4;
/// Bodies shorter than this many words get no sketch, so thin landing
/// copy cannot collide with other thin copy.
pub const MIN_WORDS: usize = 50;

/// The MinHash sketch of one body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sketch([u64; HASHES]);

impl Sketch {
    /// Sketches `body` (markdown without frontmatter), or `None` when it
    /// has fewer than [`MIN_WORDS`] words.
    pub fn of(body: &str) -> Option<Self> {
        let words = words(body);
        if words.len() < MIN_WORDS {
            return None;
        }
        let shingles: HashSet<u64> = words.windows(SHINGLE).map(fnv1a).collect();
        let mut mins = [u64::MAX; HASHES];
        for shingle in shingles {
            for (slot, min) in mins.iter_mut().enumerate() {
                *min = (*min).min(mix(shingle, slot as u64));
            }
        }
        Some(Sketch(mins))
    }

    /// The estimated Jaccard similarity of the two bodies' shingle sets.
    pub fn similarity(&self, other: &Sketch) -> f64 {
        let equal = self.0.iter().zip(&other.0).filter(|(a, b)| a == b).count();
        equal as f64 / HASHES as f64
    }
}

/// The sketches of the notes written so far, by item key.
#[derive(Debug, Default)]
pub struct SketchIndex {
    entries: Vec<(ItemKey, Sketch)>,
}

/// The closest earlier note at or above [`THRESHOLD`].
#[derive(Debug, Clone, PartialEq)]
pub struct NearCopy {
    pub key: ItemKey,
    pub similarity: f64,
}

impl SketchIndex {
    /// Sketches every note under the raw root, `<root>/<source>/<id>.md`,
    /// keyed by source and id. Folders that name no source and files that
    /// are not `<id>.md` (a `.md.tmp`) are ignored; a missing root is an
    /// empty index.
    ///
    /// # Errors
    /// A folder or note that cannot be read.
    pub fn load(root: &Path) -> io::Result<Self> {
        let mut index = SketchIndex::default();
        let listing = match fs::read_dir(root) {
            Ok(listing) => listing,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(index),
            Err(e) => return Err(e),
        };
        for entry in listing {
            let path = entry?.path();
            let kind = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(SourceKind::parse);
            if let Some(kind) = kind.filter(|_| path.is_dir()) {
                index.load_source(&path, kind)?;
            }
        }
        Ok(index)
    }

    fn load_source(&mut self, dir: &Path, kind: SourceKind) -> io::Result<()> {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let Some(key) = note_key(&path, kind) else {
                continue;
            };
            let markdown = fs::read_to_string(&path)?;
            if is_fetched_page(&markdown) {
                self.set(&key, Sketch::of(note_body(&markdown)));
            }
        }
        Ok(())
    }

    /// Records the sketch of the note just written for `key`, replacing
    /// any sketch of an earlier version of that note (a retry after a crash
    /// rewrites it); `None` when the new note is too short for one.
    pub fn set(&mut self, key: &ItemKey, sketch: Option<Sketch>) {
        self.entries.retain(|(other, _)| other != key);
        if let Some(sketch) = sketch {
            self.entries.push((key.clone(), sketch));
        }
    }

    /// The most similar other note **of the same source** at or above
    /// [`THRESHOLD`]; on a tie, the lowest key, so the answer does not
    /// depend on load order. Notes of other sources are never matched, so
    /// an equal id elsewhere (`reddit/11` beside `raindrop/11`) neither
    /// aliases the note nor suppresses it.
    pub fn near_copy(&self, key: &ItemKey, sketch: &Sketch) -> Option<NearCopy> {
        self.entries
            .iter()
            .filter(|(other, _)| other.source() == key.source() && other != key)
            .map(|(other, s)| NearCopy {
                key: other.clone(),
                similarity: sketch.similarity(s),
            })
            .filter(|m| m.similarity >= THRESHOLD)
            .max_by(|a, b| {
                a.similarity
                    .total_cmp(&b.similarity)
                    .then_with(|| b.key.cmp(&a.key))
            })
    }
}

/// `<id>.md` in a source's folder names that source's note; anything else
/// (a `.md.tmp`, an id the key rules refuse) does not.
fn note_key(path: &Path, kind: SourceKind) -> Option<ItemKey> {
    if path.extension()? != "md" {
        return None;
    }
    ItemKey::new(kind, path.file_stem()?.to_str()?).ok()
}

/// Whether a note is a clipped page: its frontmatter names the
/// `fetch_path` it came by. A rendered document (a Reddit thread, #1664)
/// has none and is never indexed, at load as in [`crate::runner`], so
/// whether a page is a near copy does not depend on which run wrote the
/// document.
pub fn is_fetched_page(markdown: &str) -> bool {
    let Some(rest) = markdown.strip_prefix("---\n") else {
        return false;
    };
    let frontmatter = rest.find("\n---\n").map_or(rest, |end| &rest[..end]);
    frontmatter.lines().any(|line| {
        line.strip_prefix("fetch_path:")
            .is_some_and(|value| !value.trim().is_empty())
    })
}

/// The note's body: what follows the closing `---` of its frontmatter, or
/// the whole text when it has none.
pub fn note_body(markdown: &str) -> &str {
    let Some(rest) = markdown.strip_prefix("---\n") else {
        return markdown;
    };
    match rest.find("\n---\n") {
        Some(end) => &rest[end + 5..],
        None => markdown,
    }
}

/// Lowercased alphanumeric words of at least two characters, with link
/// targets, code spans and bare URLs left out: they differ between a page
/// and its copy (tracking parameters) or carry no prose.
fn words(body: &str) -> Vec<String> {
    let prose = strip_code_and_targets(body);
    prose
        .split_whitespace()
        .filter(|token| !token.contains("://"))
        .flat_map(|token| token.split(|c: char| !c.is_alphanumeric()))
        .filter(|w| w.chars().count() > 1)
        .map(str::to_lowercase)
        .collect()
}

/// Drops code spans (a backtick run up to the next run of the same length)
/// and markdown link targets `](...)` on one line. An unmatched delimiter
/// is kept as text, so a stray backtick never hides the rest of a page.
fn strip_code_and_targets(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    let mut rest = body;
    while let Some(c) = rest.chars().next() {
        if let Some(after) = skip_code_span(rest).or_else(|| skip_link_target(rest)) {
            out.push(' ');
            rest = after;
            continue;
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// After the code span `text` opens with, if it closes.
fn skip_code_span(text: &str) -> Option<&str> {
    let run = text.len() - text.trim_start_matches('`').len();
    if run == 0 {
        return None;
    }
    let mut at = run;
    while let Some(found) = text[at..].find('`') {
        let start = at + found;
        let len = text[start..].len() - text[start..].trim_start_matches('`').len();
        if len == run {
            return Some(&text[start + len..]);
        }
        at = start + len;
    }
    None
}

/// After the link target `text` opens with (`](` to `)` on the same line).
fn skip_link_target(text: &str) -> Option<&str> {
    let target = text.strip_prefix("](")?;
    let line = target.split('\n').next().unwrap_or_default();
    let close = line.find(')')?;
    Some(&target[close + 1..])
}

/// FNV-1a 64 over the words, separated so `["ab","c"]` and `["a","bc"]`
/// differ. Hand-written because `DefaultHasher` may change between Rust
/// releases, and sketches must compare across runs.
fn fnv1a(words: &[String]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for word in words {
        for byte in word.bytes().chain(std::iter::once(b' ')) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(PRIME);
        }
    }
    hash
}

/// The shingle's hash under seed `slot`: splitmix64's finaliser, one
/// independent-looking permutation per slot.
fn mix(hash: u64, slot: u64) -> u64 {
    let mut z = hash ^ slot.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `n` distinct words of prose, deterministic, starting at `from`.
    fn prose(from: usize, n: usize) -> String {
        (from..from + n)
            .map(|i| format!("word{i}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn identical_bodies_are_fully_similar() {
        let a = Sketch::of(&prose(0, 300)).unwrap();
        assert_eq!(a.similarity(&a.clone()), 1.0);
    }

    #[test]
    fn a_copy_wrapped_in_boilerplate_is_a_near_copy() {
        let article = prose(0, 250);
        let copy = format!(
            "Contents\n\n## Takeaways\n\n{}\n\n{article}\n\nReporting is indexed from elsewhere. {}",
            prose(5000, 60),
            prose(6000, 60)
        );
        let s = Sketch::of(&article)
            .unwrap()
            .similarity(&Sketch::of(&copy).unwrap());
        assert!(s >= THRESHOLD, "copy scored {s}");
    }

    #[test]
    fn different_bodies_with_shared_vocabulary_are_not() {
        // Same words, different order: no 5-word run in common.
        let a = prose(0, 200);
        let b: Vec<String> = (0..200).rev().map(|i| format!("word{i}")).collect();
        let s = Sketch::of(&a)
            .unwrap()
            .similarity(&Sketch::of(&b.join(" ")).unwrap());
        assert!(s < 0.1, "reordered text scored {s}");
    }

    #[test]
    fn short_bodies_get_no_sketch() {
        assert_eq!(Sketch::of(&prose(0, MIN_WORDS - 1)), None);
        assert!(Sketch::of(&prose(0, MIN_WORDS)).is_some());
    }

    #[test]
    fn link_targets_code_and_urls_are_ignored() {
        let base = prose(0, 120);
        let tracked = base.replacen(
            "word10",
            "[word10](https://e.com/a?utm_source=x) `let x = 1;` https://t.co/abc",
            1,
        );
        assert_eq!(Sketch::of(&base), Sketch::of(&tracked));
    }

    #[test]
    fn sketches_are_stable_across_runs() {
        // Pinned: a change to tokenising or hashing breaks comparison with
        // notes sketched by an older build, so it must be deliberate.
        let s = Sketch::of(&prose(0, 60)).unwrap();
        assert_eq!(fnv1a(&["ab".into(), "c".into()]), 0x9719_c72e_b5b5_ddc5);
        assert_ne!(
            fnv1a(&["ab".into(), "c".into()]),
            fnv1a(&["a".into(), "bc".into()])
        );
        assert_eq!(
            (s.0[0], s.0[63]),
            (0x05f2_4e24_f1c4_59d3, 0x02cd_f309_af11_d7f4)
        );
    }

    #[test]
    fn note_body_skips_frontmatter() {
        assert_eq!(note_body("---\ntitle: x\n---\nbody\n"), "body\n");
        assert_eq!(note_body("no frontmatter"), "no frontmatter");
        assert_eq!(note_body("---\nunclosed"), "---\nunclosed");
    }

    fn rd(id: u64) -> ItemKey {
        ItemKey::raindrop(id)
    }

    #[test]
    fn index_finds_the_closest_other_note_and_breaks_ties_by_key() {
        let article = Sketch::of(&prose(0, 200)).unwrap();
        let mut index = SketchIndex::default();
        index.set(&rd(9), Some(article.clone()));
        index.set(&rd(3), Some(article.clone()));
        index.set(&rd(5), Sketch::of(&prose(1000, 200)));
        let hit = index.near_copy(&rd(7), &article).unwrap();
        assert_eq!((hit.key, hit.similarity), (rd(3), 1.0));
        assert_eq!(
            index.near_copy(&rd(3), &Sketch::of(&prose(2000, 200)).unwrap()),
            None
        );
    }

    #[test]
    fn index_never_matches_a_key_to_itself() {
        let article = Sketch::of(&prose(0, 200)).unwrap();
        let mut index = SketchIndex::default();
        index.set(&rd(4), Some(article.clone()));
        assert_eq!(index.near_copy(&rd(4), &article), None);
    }

    #[test]
    fn an_equal_id_in_another_source_neither_aliases_nor_matches() {
        let article = Sketch::of(&prose(0, 200)).unwrap();
        let reddit: ItemKey = "reddit/11".parse().unwrap();
        let mut index = SketchIndex::default();
        index.set(&rd(11), Some(article.clone()));
        // Not treated as the same note, and not a copy across sources.
        assert_eq!(index.near_copy(&reddit, &article), None);
        // Setting the reddit note leaves the raindrop one in place.
        index.set(&reddit, Some(article.clone()));
        assert_eq!(index.near_copy(&rd(12), &article).unwrap().key, rd(11));
    }

    #[test]
    fn an_unmatched_backtick_or_link_keeps_the_rest_of_the_page() {
        let intro = prose(0, 60);
        let a = format!("{intro} a stray ` then {}", prose(1000, 200));
        let b = format!("{intro} a stray ` then {}", prose(2000, 200));
        let s = Sketch::of(&a).unwrap().similarity(&Sketch::of(&b).unwrap());
        assert!(s < THRESHOLD, "stray backtick scored {s}");
        let c = format!("{intro} broken ](link {}", prose(1000, 200));
        let d = format!("{intro} broken ](link {}", prose(2000, 200));
        let s = Sketch::of(&c).unwrap().similarity(&Sketch::of(&d).unwrap());
        assert!(s < THRESHOLD, "unclosed link target scored {s}");
    }

    #[test]
    fn fenced_and_double_backtick_code_is_dropped() {
        let base = prose(0, 120);
        let fenced = base.replacen("word10", "word10\n```\nlet a = `b`;\n```\n", 1);
        let double = base.replacen("word10", "word10 ``a ` b``", 1);
        assert_eq!(Sketch::of(&base), Sketch::of(&fenced));
        assert_eq!(Sketch::of(&base), Sketch::of(&double));
    }

    #[test]
    fn a_rewritten_note_replaces_its_old_sketch() {
        let old = Sketch::of(&prose(0, 200)).unwrap();
        let mut index = SketchIndex::default();
        index.set(&rd(8), Some(old.clone()));
        index.set(&rd(8), Sketch::of(&prose(1000, 200)));
        assert_eq!(index.near_copy(&rd(9), &old), None);
        index.set(&rd(8), None);
        assert!(index.entries.is_empty());
    }

    #[test]
    fn load_reads_the_raw_root_by_source_and_ignores_other_files() {
        let root = std::env::temp_dir().join(format!("similar-load-{}", std::process::id()));
        let note = format!("---\nt: a\nfetch_path: live\n---\n{}", prose(0, 200));
        let document = format!("---\nt: a\nreddit_kind: post\n---\n{}", prose(0, 200));
        fs::create_dir_all(root.join("raindrop")).unwrap();
        fs::write(root.join("raindrop").join("15.md"), &document).unwrap();
        for (dir, file) in [
            ("raindrop", "11.md"),
            ("raindrop", "12.md.tmp"),
            ("raindrop", "notes.txt"),
            ("unknown", "13.md"),
        ] {
            fs::create_dir_all(root.join(dir)).unwrap();
            fs::write(root.join(dir).join(file), &note).unwrap();
        }
        fs::write(root.join("14.md"), &note).unwrap();
        let index = SketchIndex::load(&root).unwrap();
        fs::remove_dir_all(&root).unwrap();
        let article = Sketch::of(&prose(0, 200)).unwrap();
        assert_eq!(index.near_copy(&rd(99), &article).unwrap().key, rd(11));
        assert_eq!(index.entries.len(), 1, "the document (15) is not indexed");
        assert!(SketchIndex::load(&root).unwrap().entries.is_empty());
    }

    #[test]
    fn only_notes_with_a_fetch_path_are_pages() {
        assert!(is_fetched_page(
            "---\ntitle: x\nfetch_path: wayback\n---\nbody"
        ));
        assert!(!is_fetched_page("---\ntitle: x\nfetch_path:\n---\nbody"));
        assert!(!is_fetched_page(
            "---\nreddit_kind: post\n---\nfetch_path: live\n"
        ));
        assert!(!is_fetched_page("fetch_path: live\n"));
    }
}
