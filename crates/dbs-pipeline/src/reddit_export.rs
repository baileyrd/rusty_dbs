//! Reddit's data export as a backlog (Mill Board #1665).
//!
//! The export (reddit.com/settings/data-request) holds `saved_posts.csv`
//! and `saved_comments.csv`, each `id,permalink` with the bare base-36 id.
//! Only the ids are used: the saves are fetched again by fullname through
//! [`crate::reddit::RedditSaved`]'s `by_ids`, because the export carries
//! no text. Rows are validated here, at the boundary; a bad row is
//! reported with its file and line and never reaches a request.
//!
//! The export also settles Reddit's listing cap: [`CapReport`] compares
//! its saves with what a full walk of the saved feed returns.

use std::collections::HashSet;
use std::fmt;
use std::path::Path;

/// The export's file of saved posts.
pub const POSTS_FILE: &str = "saved_posts.csv";
/// The export's file of saved comments.
pub const COMMENTS_FILE: &str = "saved_comments.csv";

/// A row the export holds but the import cannot use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadRow {
    pub file: &'static str,
    /// 1-based, the header being line 1.
    pub line: usize,
    pub reason: String,
}

impl fmt::Display for BadRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.file, self.line, self.reason)
    }
}

/// The saves of one export, as fullnames.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Export {
    /// Posts then comments, each in file order, each fullname once.
    pub saves: Vec<String>,
    pub posts: usize,
    pub comments: usize,
    pub bad_rows: Vec<BadRow>,
}

/// Reads `saved_posts.csv` and `saved_comments.csv` from `dir`.
///
/// # Errors
/// `dir` holds neither file, a file cannot be read, or a file has no
/// `id` column (which means it is not the export's).
pub fn load(dir: &Path) -> Result<Export, String> {
    let read = |name: &str| -> Result<Option<String>, String> {
        let path = dir.join(name);
        match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    };
    let posts = read(POSTS_FILE)?;
    let comments = read(COMMENTS_FILE)?;
    if posts.is_none() && comments.is_none() {
        return Err(format!(
            "{} holds neither {POSTS_FILE} nor {COMMENTS_FILE}; point --export at the \
             unzipped Reddit data export",
            dir.display()
        ));
    }
    let mut export = Export::default();
    if let Some(text) = posts {
        export.posts = add_rows(&mut export, &text, SaveKind::Post)?;
    }
    if let Some(text) = comments {
        export.comments = add_rows(&mut export, &text, SaveKind::Comment)?;
    }
    Ok(export)
}

/// Which export file a row came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveKind {
    Post,
    Comment,
}

impl SaveKind {
    fn prefix(self) -> &'static str {
        match self {
            SaveKind::Post => "t3_",
            SaveKind::Comment => "t1_",
        }
    }

    fn file(self) -> &'static str {
        match self {
            SaveKind::Post => POSTS_FILE,
            SaveKind::Comment => COMMENTS_FILE,
        }
    }
}

/// Adds one file's valid, new fullnames to `export`; returns how many.
fn add_rows(export: &mut Export, text: &str, kind: SaveKind) -> Result<usize, String> {
    let (ids, bad) = parse_csv(text, kind)?;
    export.bad_rows.extend(bad);
    let seen: HashSet<String> = export.saves.iter().cloned().collect();
    let before = export.saves.len();
    export
        .saves
        .extend(ids.into_iter().filter(|id| !seen.contains(id)));
    Ok(export.saves.len() - before)
}

/// The fullnames in one export file, each once, in file order, and the
/// rows refused. A row is refused when its field count differs from the
/// header's, or its id is not a base-36 Reddit id (a `t3_`/`t1_` prefix
/// matching the file is accepted).
///
/// # Errors
/// The file is empty or its header has no `id` column.
pub fn parse_csv(text: &str, kind: SaveKind) -> Result<(Vec<String>, Vec<BadRow>), String> {
    let mut lines = text
        .trim_start_matches('\u{feff}')
        .lines()
        .enumerate()
        .map(|(n, line)| (n + 1, line.trim_end_matches('\r')));
    let (_, header) = lines
        .next()
        .ok_or_else(|| format!("{} is empty", kind.file()))?;
    let header = split_row(header).map_err(|e| format!("{} header: {e}", kind.file()))?;
    let id_column = header
        .iter()
        .position(|h| h.trim().eq_ignore_ascii_case("id"))
        .ok_or_else(|| format!("{} has no id column", kind.file()))?;
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    let mut bad = Vec::new();
    for (line, row) in lines.filter(|(_, row)| !row.trim().is_empty()) {
        match parse_row(row, header.len(), id_column, kind) {
            Ok(id) if seen.insert(id.clone()) => ids.push(id),
            Ok(_) => {}
            Err(reason) => bad.push(BadRow {
                file: kind.file(),
                line,
                reason,
            }),
        }
    }
    Ok((ids, bad))
}

fn parse_row(row: &str, width: usize, id_column: usize, kind: SaveKind) -> Result<String, String> {
    let fields = split_row(row)?;
    if fields.len() != width {
        return Err(format!("{} fields, the header has {width}", fields.len()));
    }
    let raw = fields[id_column].trim();
    let id = raw.strip_prefix(kind.prefix()).unwrap_or(raw);
    let valid = (1..=13).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    if !valid {
        return Err(format!("not a Reddit id: {raw:?}"));
    }
    Ok(format!("{}{id}", kind.prefix()))
}

/// One CSV row's fields (RFC 4180 quoting: `"a,b"` and `""` inside quotes).
/// Rows never span lines in Reddit's export, which holds ids and URLs.
fn split_row(row: &str) -> Result<Vec<String>, String> {
    let mut fields = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut chars = row.chars().peekable();
    while let Some(c) = chars.next() {
        match (c, quoted) {
            ('"', true) if chars.peek() == Some(&'"') => {
                field.push('"');
                chars.next();
            }
            ('"', true) => quoted = false,
            ('"', false) if field.is_empty() => quoted = true,
            (',', false) => fields.push(std::mem::take(&mut field)),
            (c, _) => field.push(c),
        }
    }
    if quoted {
        return Err("unterminated quote".to_string());
    }
    fields.push(field);
    Ok(fields)
}

/// The export against a full walk of the saved feed: settles whether
/// Reddit's saved listing stops near 1,000 items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapReport {
    /// Saves in the export.
    pub exported: usize,
    /// Saves the walk returned.
    pub walked: usize,
    /// The walk reached the listing's end (else nothing is measured).
    pub walk_complete: bool,
    /// Saves in both.
    pub in_both: usize,
    /// Saves only in the export: past the cap, or unsaved since the export.
    pub only_exported: usize,
    /// Saves only in the walk: made after the export.
    pub only_walked: usize,
}

impl CapReport {
    /// Compares the export's saves with the walk's fullnames.
    pub fn new(export: &Export, walked: &[String], walk_complete: bool) -> Self {
        let exported: HashSet<&str> = export.saves.iter().map(String::as_str).collect();
        let walked_set: HashSet<&str> = walked.iter().map(String::as_str).collect();
        let in_both = exported.intersection(&walked_set).count();
        CapReport {
            exported: exported.len(),
            walked: walked_set.len(),
            walk_complete,
            in_both,
            only_exported: exported.len() - in_both,
            only_walked: walked_set.len() - in_both,
        }
    }

    /// The verdict in one sentence.
    pub fn verdict(&self) -> String {
        if !self.walk_complete {
            return "not measured: the walk did not reach the end of the saved listing".to_string();
        }
        if self.only_exported == 0 {
            return format!(
                "no cap seen: the listing returned all {} exported saves",
                self.exported
            );
        }
        format!(
            "the saved listing ends after {} saves; {} exported saves are only in the export \
             (past the cap, or unsaved since the export)",
            self.walked, self.only_exported
        )
    }
}

impl fmt::Display for CapReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "exported saves:\t{}", self.exported)?;
        writeln!(
            f,
            "walked saves:\t{} (listing end reached: {})",
            self.walked, self.walk_complete
        )?;
        writeln!(f, "in both:\t{}", self.in_both)?;
        writeln!(f, "only exported:\t{}", self.only_exported)?;
        writeln!(f, "only walked:\t{}", self.only_walked)?;
        write!(f, "cap:\t{}", self.verdict())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ids_and_rejects_bad_rows_at_the_boundary() {
        let text = "\u{feff}id,permalink\r\n\
            abc123,https://www.reddit.com/r/rust/comments/abc123/x/\r\n\
            \r\n\
            t3_def,\"https://www.reddit.com/r/a,b/comments/def/\"\r\n\
            abc123,https://dup\r\n\
            ABC,https://upper\r\n\
            t1_ghi,https://wrong-prefix\r\n\
            ../etc,https://traversal\r\n\
            only-one-field\r\n\
            \"unterminated,https://x\r\n\
            ,https://empty-id\r\n";
        let (ids, bad) = parse_csv(text, SaveKind::Post).expect("parsed");
        assert_eq!(ids, ["t3_abc123", "t3_def"]);
        let lines: Vec<usize> = bad.iter().map(|b| b.line).collect();
        assert_eq!(lines, [6, 7, 8, 9, 10, 11]);
        assert!(bad.iter().all(|b| b.file == POSTS_FILE));
        assert!(bad[3].reason.contains("1 fields"), "{}", bad[3]);
        assert!(bad[4].reason.contains("unterminated"), "{}", bad[4]);
    }

    #[test]
    fn finds_the_id_column_anywhere_and_refuses_a_file_without_one() {
        let (ids, bad) = parse_csv("permalink,ID\nhttps://x,qq1\n", SaveKind::Comment).expect("ok");
        assert_eq!(ids, ["t1_qq1"]);
        assert!(bad.is_empty());
        assert!(parse_csv("permalink\nhttps://x\n", SaveKind::Post).is_err());
        assert!(parse_csv("", SaveKind::Post).is_err());
    }

    #[test]
    fn load_reads_both_files_and_needs_at_least_one() {
        let dir = std::env::temp_dir().join(format!("dbs-reddit-export-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        assert!(load(&dir).unwrap_err().contains("neither"));
        std::fs::write(
            dir.join(POSTS_FILE),
            "id,permalink\na1,https://x\nbad!,https://y\n",
        )
        .expect("write");
        std::fs::write(dir.join(COMMENTS_FILE), "id,permalink\nc1,https://z\n").expect("write");
        let export = load(&dir).expect("export");
        assert_eq!(export.saves, ["t3_a1", "t1_c1"]);
        assert_eq!((export.posts, export.comments), (1, 1));
        assert_eq!(export.bad_rows.len(), 1);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    fn export(saves: &[&str]) -> Export {
        Export {
            saves: saves.iter().map(|s| s.to_string()).collect(),
            ..Export::default()
        }
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn the_cap_report_compares_the_export_with_a_full_walk() {
        let old = export(&["t3_a", "t3_b", "t1_c", "t3_d"]);
        let capped = CapReport::new(&old, &names(&["t3_new", "t3_a", "t3_b"]), true);
        assert_eq!(
            (
                capped.exported,
                capped.walked,
                capped.in_both,
                capped.only_exported,
                capped.only_walked
            ),
            (4, 3, 2, 2, 1)
        );
        assert!(
            capped.verdict().contains("ends after 3 saves"),
            "{}",
            capped.verdict()
        );

        let all = CapReport::new(&old, &names(&["t3_a", "t3_b", "t1_c", "t3_d"]), true);
        assert!(all.verdict().starts_with("no cap seen"));

        let partial = CapReport::new(&old, &names(&["t3_a"]), false);
        assert!(partial.verdict().starts_with("not measured"));
        assert!(partial.to_string().contains("only exported:\t3"));
    }
}
