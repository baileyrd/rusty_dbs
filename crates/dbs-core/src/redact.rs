//! Masks credentials in text bound for logs, job output or stored errors.
//!
//! Connectors and the browser-login script talk to sites with cookies and
//! tokens; their stderr and error messages are echoed to the terminal, the
//! web job log and the run's `error` column. [`redact`] is the one choke
//! point those paths go through.

use std::borrow::Cow;

/// What a masked value is replaced with.
pub const MASK: &str = "[redacted]";

/// Key names (lowercase substrings) whose value is a credential.
const SENSITIVE_KEYS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "session",
    "cookie",
    "authorization",
    "client_secret",
];

/// Returns `text` with credential values replaced by [`MASK`]: Netscape
/// cookie rows, `Cookie:`/`Authorization:` headers, `Bearer` tokens and
/// `key=value` / `"key": "value"` pairs whose key names a credential.
/// Borrows when nothing needed masking.
pub fn redact(text: &str) -> Cow<'_, str> {
    // Rows and headers are line-shaped; pairs may span lines (pretty JSON).
    let by_line: String = text.split_inclusive('\n').map(redact_line).collect();
    let out = redact_pairs(&by_line);
    if out == text {
        Cow::Borrowed(text)
    } else {
        Cow::Owned(out)
    }
}

/// Masks the line-shaped credentials: cookie rows and credential headers.
fn redact_line(line: &str) -> Cow<'_, str> {
    let (body, eol) = match line.strip_suffix('\n') {
        Some(b) => (b, "\n"),
        None => (line, ""),
    };
    if let Some(masked) = redact_cookie_row(body) {
        return Cow::Owned(format!("{masked}{eol}"));
    }
    let masked = redact_headers(body);
    if masked == body {
        Cow::Borrowed(line)
    } else {
        Cow::Owned(format!("{masked}{eol}"))
    }
}

/// Redacts a stream line by line without losing multi-line context.
///
/// A line that ends on a credential key (or on its `:`/`=`) is held back and
/// joined with the following line(s), so a value printed on the next line is
/// still masked. Everything else is emitted as soon as it arrives.
#[derive(Debug, Default)]
pub struct StreamRedactor {
    held: String,
    held_lines: usize,
}

/// Most lines one pending key may wait for its value.
const MAX_HELD_LINES: usize = 8;

impl StreamRedactor {
    /// Feeds one line (with or without its newline). Returns redacted text
    /// ready to emit, or `None` while the line is held for context.
    pub fn push(&mut self, line: &str) -> Option<String> {
        // While a key waits for its value, blank lines only collapse into one
        // separator: they cost no budget and no memory.
        if !self.held.is_empty() && line.trim().is_empty() {
            if !self.held.ends_with(char::is_whitespace) {
                self.held.push('\n');
            }
            return None;
        }
        self.held.push_str(line);
        self.held_lines += 1;
        match awaiting_value_at(&self.held) {
            None => Some(self.take()),
            Some(_) if self.held_lines < MAX_HELD_LINES => None,
            // Out of budget but the key is still unanswered: emit what came
            // before it and keep waiting on the key itself.
            Some(key_start) => {
                let tail = self.held.split_off(key_start);
                let out = redact(&std::mem::replace(&mut self.held, tail)).into_owned();
                self.held_lines = 1;
                (!out.is_empty()).then_some(out)
            }
        }
    }

    /// Flushes whatever is still held (call at end of stream).
    pub fn finish(&mut self) -> Option<String> {
        (!self.held.is_empty()).then(|| self.take())
    }

    fn take(&mut self) -> String {
        self.held_lines = 0;
        redact(&std::mem::take(&mut self.held)).into_owned()
    }
}

/// If `text` ends on a credential key, optionally followed by a closing
/// quote, blanks and a `:`/`=` (its value has not arrived yet), the byte
/// index where that key starts.
fn awaiting_value_at(text: &str) -> Option<usize> {
    let t = text.trim_end();
    let t = t.strip_suffix([':', '=']).unwrap_or(t).trim_end();
    let t = t.strip_suffix(['"', '\'']).unwrap_or(t);
    let is_key = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-');
    let key_start = t
        .char_indices()
        .rev()
        .take_while(|&(_, c)| is_key(c))
        .last()
        .map_or(t.len(), |(i, _)| i);
    let key = t[key_start..].to_ascii_lowercase();
    let sensitive = !key.is_empty() && SENSITIVE_KEYS.iter().any(|k| key.contains(k));
    sensitive.then_some(key_start)
}

/// A Netscape cookie row has 7 tab-separated fields; the last is the value.
fn redact_cookie_row(line: &str) -> Option<String> {
    let fields: Vec<&str> = line.split('\t').collect();
    if fields.len() != 7 || line.starts_with('#') && !line.starts_with("#HttpOnly_") {
        return None;
    }
    Some(format!("{}\t{MASK}", fields[..6].join("\t")))
}

/// Masks everything after `Cookie:`, `Set-Cookie:`, `Authorization:` and
/// the token after `Bearer `.
fn redact_headers(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    for header in ["set-cookie:", "cookie:", "authorization:"] {
        if let Some(i) = lower.find(header) {
            return format!("{} {MASK}", &line[..i + header.len()]);
        }
    }
    match lower.find("bearer ") {
        Some(i) => {
            let start = i + "bearer ".len();
            let end = line[start..]
                .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\''))
                .map_or(line.len(), |n| start + n);
            format!("{}{MASK}{}", &line[..start], &line[end..])
        }
        None => line.to_string(),
    }
}

/// Length of the value at the start of `value`: through the closing quote
/// (honouring `\\` escapes) when `quoted`, else up to a delimiter.
fn value_len(value: &str, quoted: Option<char>) -> usize {
    let mut escaped = false;
    for (i, c) in value.char_indices() {
        match quoted {
            Some(q) if !escaped && c == q => return i,
            Some(_) => escaped = c == '\\' && !escaped,
            None if c.is_whitespace() || matches!(c, '&' | ';' | ',' | '"' | '\'') => return i,
            None => {}
        }
    }
    value.len()
}

/// Parses what sits between a key and its value: an optional closing quote
/// of the key, optional blanks, `:` or `=`, optional blanks, and an optional
/// opening quote of the value. Returns its byte length and that quote.
fn parse_separator(after: &str) -> Option<(usize, Option<char>)> {
    let blanks = |s: &str| s.len() - s.trim_start_matches([' ', '\t', '\r', '\n']).len();
    let mut i = usize::from(after.starts_with(['"', '\'']));
    i += blanks(&after[i..]);
    if !after[i..].starts_with([':', '=']) {
        return None;
    }
    i += 1;
    i += blanks(&after[i..]);
    match after[i..].chars().next() {
        Some(q @ ('"' | '\'')) => Some((i + 1, Some(q))),
        _ => Some((i, None)),
    }
}

/// An unquoted "value" that is itself a credential `key:`/`key=` is the next
/// key of a chain, not a credential: leave it to be parsed as a key. Padded
/// base64 (`ZHVtbXk=`) is not a key, so it is still masked.
fn is_key_awaiting_value(value: &str, quote: Option<char>) -> bool {
    let word = &value[..value_len(value, None)];
    let Some(key) = word.strip_suffix([':', '=']).filter(|_| quote.is_none()) else {
        return false;
    };
    // Same notion of "key" as `redact_pairs`: the trailing run of key chars,
    // so a dotted `auth.token:` chains like a plain `token:`.
    let segment = key
        .rsplit(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    !segment.is_empty() && SENSITIVE_KEYS.iter().any(|k| segment.contains(k))
}

/// Masks the value of each `key=value`, `key: value`, `key="value"` or
/// `"key": "value"` pair whose key contains a [`SENSITIVE_KEYS`] entry.
fn redact_pairs(line: &str) -> String {
    let is_key = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-');
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while !rest.is_empty() {
        let key_end = rest.find(|c: char| !is_key(c)).unwrap_or(rest.len());
        let (key, after) = rest.split_at(key_end);
        out.push_str(key);
        let lower = key.to_ascii_lowercase();
        let sensitive = SENSITIVE_KEYS.iter().any(|k| lower.contains(k));
        let sep = parse_separator(after);
        match (sensitive, sep) {
            (true, Some((sep_len, quote)))
                if sep_len < after.len() && !is_key_awaiting_value(&after[sep_len..], quote) =>
            {
                let (sep, value) = after.split_at(sep_len);
                out.push_str(sep);
                out.push_str(MASK);
                rest = &value[value_len(value, quote)..];
            }
            _ => {
                let mut chars = after.chars();
                match chars.next() {
                    Some(c) => {
                        out.push(c);
                        rest = chars.as_str();
                    }
                    None => break,
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_text_is_borrowed() {
        assert!(matches!(redact("fetched 20 items\n"), Cow::Borrowed(_)));
    }

    #[test]
    fn netscape_cookie_row_keeps_everything_but_the_value() {
        let row = ".reddit.com\tTRUE\t/\tTRUE\t0\treddit_session\tabc123\n";
        assert_eq!(
            redact(row),
            format!(".reddit.com\tTRUE\t/\tTRUE\t0\treddit_session\t{MASK}\n")
        );
    }

    #[test]
    fn comment_lines_in_a_cookie_file_survive() {
        let header = "# Netscape HTTP Cookie File\n";
        assert_eq!(redact(header), header);
    }

    #[test]
    fn headers_are_masked() {
        assert_eq!(redact("Cookie: a=1; b=2"), format!("Cookie: {MASK}"));
        assert_eq!(
            redact("> Authorization: Bearer xyz"),
            format!("> Authorization: {MASK}")
        );
        assert_eq!(redact("got Bearer xyz ok"), format!("got Bearer {MASK} ok"));
    }

    #[test]
    fn credential_pairs_are_masked_and_others_kept() {
        assert_eq!(
            redact("GET /x?limit=5&access_token=s3cr3t&after=t3_1"),
            format!("GET /x?limit=5&access_token={MASK}&after=t3_1")
        );
        assert_eq!(
            redact(r#"{"refresh_token": "abc", "name": "bob"}"#),
            format!(r#"{{"refresh_token": "{MASK}", "name": "bob"}}"#)
        );
        assert_eq!(
            redact("reddit_session=abc;"),
            format!("reddit_session={MASK};")
        );
    }

    #[test]
    fn quoted_values_are_consumed_through_the_closing_quote() {
        assert_eq!(
            redact(r#"token="dummy secret" ok"#),
            format!(r#"token="{MASK}" ok"#)
        );
        assert_eq!(
            redact(r#"{"Authorization": "Basic dummy-credential", "n": 1}"#),
            format!(r#"{{"Authorization": "{MASK}", "n": 1}}"#)
        );
        assert_eq!(
            redact(r#"{"api_key":"a\"b c","x":"y"}"#),
            format!(r#"{{"api_key":"{MASK}","x":"y"}}"#)
        );
        assert_eq!(redact("secret='a b' z"), format!("secret='{MASK}' z"));
    }

    #[test]
    fn json_whitespace_layouts_are_all_masked() {
        for layout in [
            r#"{"password":"dummy"}"#,
            r#"{"password" : "dummy"}"#,
            r#"{"password" :"dummy"}"#,
            "{\"password\":\t\"dummy\"}",
            r#"{ "password":   "dummy" }"#,
            r#"{"password": 'dummy'}"#.replace('\'', "\"").as_str(),
        ] {
            let out = redact(layout);
            assert!(!out.contains("dummy"), "{layout:?} -> {out:?}");
            assert!(out.contains(MASK), "{layout:?} -> {out:?}");
        }
        assert_eq!(
            redact(r#"{"password" : "du\"mmy", "ok" : "keep"}"#),
            format!(r#"{{"password" : "{MASK}", "ok" : "keep"}}"#)
        );
    }

    #[test]
    fn json_values_across_line_breaks_are_masked() {
        for text in [
            "{\"password\":\n\"dummy-value\"}",
            "{\"password\":\r\"dummy-value\"}",
            "{\"password\":\r\n  \"dummy-value\"}",
            "{\n  \"password\"\n  :\n  \"dummy-value\",\n  \"ok\": 1\n}",
        ] {
            let out = redact(text);
            assert!(!out.contains("dummy-value"), "{text:?} -> {out:?}");
            assert!(out.contains(MASK), "{text:?} -> {out:?}");
        }
        assert!(redact("{\n  \"ok\": \"keep\"\n}").contains("keep"));
    }

    #[test]
    fn a_stream_redactor_masks_values_arriving_on_later_lines() {
        let feed = |lines: &[&str]| {
            let mut r = StreamRedactor::default();
            let mut out: Vec<String> = lines.iter().filter_map(|l| r.push(l)).collect();
            out.extend(r.finish());
            out.concat()
        };
        let out = feed(&[
            "{\n",
            "  \"password\":\n",
            "  \"dummy-value\",\n",
            "  \"ok\": 1\n",
            "}\n",
        ]);
        assert!(!out.contains("dummy-value"), "{out:?}");
        assert!(out.contains("\"ok\": 1"), "{out:?}");
        let out = feed(&["token\n", "=\n", "dummy-value\n"]);
        assert!(!out.contains("dummy-value"), "{out:?}");
        // ordinary lines pass straight through, one per push
        let mut r = StreamRedactor::default();
        assert_eq!(r.push("progress 1\n").as_deref(), Some("progress 1\n"));
        // a dangling key at end of stream is flushed
        assert_eq!(r.push("my token\n"), None);
        assert_eq!(r.finish().as_deref(), Some("my token\n"));
    }

    #[test]
    fn a_stream_redactor_survives_blank_runs_and_the_line_budget() {
        let run = |lines: Vec<String>| {
            let mut r = StreamRedactor::default();
            let mut out: Vec<String> = lines.iter().filter_map(|l| r.push(l)).collect();
            out.extend(r.finish());
            out.concat()
        };
        let mut blanks = vec!["\"password\":\n".to_string()];
        blanks.extend(std::iter::repeat_n("\n".to_string(), 50));
        blanks.push("\"dummy-value\"\n".to_string());
        assert!(!run(blanks).contains("dummy-value"));

        let mut keys: Vec<String> = std::iter::repeat_n("token:\n".to_string(), 20).collect();
        keys.push("dummy-value\n".to_string());
        assert!(!run(keys).contains("dummy-value"));
    }

    #[test]
    fn a_stream_redactor_handles_multibyte_text() {
        let mut r = StreamRedactor::default();
        assert_eq!(
            r.push("progress \u{1f980}\n").as_deref(),
            Some("progress \u{1f980}\n")
        );
        assert_eq!(r.push("\u{e9}token\n"), None);
        assert_eq!(r.finish().as_deref(), Some("\u{e9}token\n"));
    }

    #[test]
    fn padded_base64_values_are_still_masked() {
        for text in [
            "token=ZHVtbXk=\n",
            "token: ZHVtbXk==\n",
            "{\"secret\": \"ZHVtbXk=\"}\n",
        ] {
            let out = redact(text);
            assert!(!out.contains("ZHVtbXk"), "{text:?} -> {out:?}");
        }
        let mut r = StreamRedactor::default();
        let mut out: Vec<String> = ["token=\n", "ZHVtbXk=\n"]
            .iter()
            .filter_map(|l| r.push(l))
            .collect();
        out.extend(r.finish());
        assert!(!out.concat().contains("ZHVtbXk"), "{out:?}");
    }

    #[test]
    fn dotted_key_chains_are_masked_like_plain_ones() {
        let text = "password:\nauth.token:\ndummy-value\n";
        assert!(!redact(text).contains("dummy-value"));
        let mut r = StreamRedactor::default();
        let mut out: Vec<String> = text
            .split_inclusive('\n')
            .filter_map(|l| r.push(l))
            .collect();
        out.extend(r.finish());
        assert!(!out.concat().contains("dummy-value"), "{out:?}");
    }

    #[test]
    fn non_json_text_is_unchanged_by_the_looser_separator() {
        assert_eq!(redact("the token is expired"), "the token is expired");
        assert_eq!(redact(r#"say "token" now"#), r#"say "token" now"#);
    }

    #[test]
    fn a_key_with_no_value_is_left_alone() {
        assert_eq!(redact("missing token"), "missing token");
        assert_eq!(redact("token="), "token=");
    }
}
