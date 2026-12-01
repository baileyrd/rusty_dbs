//! Where a saved item came from and its id there (design §2 of
//! `docs/design/knowledge-pipeline-reddit-youtube.md`, Mill Board #1663).
//!
//! The key names the note file (`<source>/<id>.md`) and the ledger line,
//! so the id is checked once, here, to be safe as a file name.

use std::fmt;
use std::str::FromStr;

/// A source the pipeline reads saved items from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SourceKind {
    Raindrop,
    Reddit,
    YouTube,
}

impl SourceKind {
    const ALL: [SourceKind; 3] = [
        SourceKind::Raindrop,
        SourceKind::Reddit,
        SourceKind::YouTube,
    ];

    /// The spelling in keys, folders and frontmatter.
    pub fn as_str(self) -> &'static str {
        match self {
            SourceKind::Raindrop => "raindrop",
            SourceKind::Reddit => "reddit",
            SourceKind::YouTube => "youtube",
        }
    }

    /// The kind spelled `name`, if any.
    pub fn parse(name: &str) -> Option<SourceKind> {
        Self::ALL.into_iter().find(|k| k.as_str() == name)
    }
}

impl fmt::Display for SourceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A source and an id there, such as `raindrop/1914904474`,
/// `reddit/t3_abc` or `youtube/dQw4w9WgXcQ`.
///
/// The id is 1 to 64 ASCII letters, digits, `_` or `-`, so it is always a
/// safe file name and never holds the `/` separator.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ItemKey {
    source: SourceKind,
    id: String,
}

/// Longest id accepted; every real source id is far shorter.
const MAX_ID_LEN: usize = 64;

/// Why a key was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyError(String);

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for KeyError {}

impl ItemKey {
    /// A key, if `id` is a valid id (see [`ItemKey`]).
    pub fn new(source: SourceKind, id: &str) -> Result<ItemKey, KeyError> {
        let valid = !id.is_empty()
            && id.len() <= MAX_ID_LEN
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        if !valid {
            return Err(KeyError(format!("invalid {source} id {id:?}")));
        }
        Ok(ItemKey {
            source,
            id: id.to_string(),
        })
    }

    /// A Raindrop bookmark's key; a number is always a valid id.
    pub fn raindrop(id: u64) -> ItemKey {
        ItemKey {
            source: SourceKind::Raindrop,
            id: id.to_string(),
        }
    }

    pub fn source(&self) -> SourceKind {
        self.source
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// The Raindrop bookmark id, for a Raindrop key.
    pub fn raindrop_id(&self) -> Option<u64> {
        match self.source {
            SourceKind::Raindrop => self.id.parse().ok(),
            _ => None,
        }
    }
}

impl fmt::Display for ItemKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.source, self.id)
    }
}

/// Parses the [`Display`](fmt::Display) form, `<source>/<id>`.
impl FromStr for ItemKey {
    type Err = KeyError;

    fn from_str(text: &str) -> Result<ItemKey, KeyError> {
        let (source, id) = text
            .split_once('/')
            .ok_or_else(|| KeyError(format!("key {text:?} is not <source>/<id>")))?;
        let source = SourceKind::parse(source)
            .ok_or_else(|| KeyError(format!("unknown source {source:?}")))?;
        ItemKey::new(source, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip_through_text() {
        for text in [
            "raindrop/1914904474",
            "reddit/t3_abc",
            "youtube/dQw4w9WgXcQ",
        ] {
            let key: ItemKey = text.parse().expect(text);
            assert_eq!(key.to_string(), text);
        }
        assert_eq!(
            "raindrop/7".parse::<ItemKey>().expect("key"),
            ItemKey::raindrop(7)
        );
    }

    #[test]
    fn ids_that_are_not_safe_file_names_are_refused() {
        for bad in ["", "..", "a/b", "a b", "é", &"x".repeat(MAX_ID_LEN + 1)] {
            assert!(ItemKey::new(SourceKind::Reddit, bad).is_err(), "{bad:?}");
        }
        assert!("pocket/1".parse::<ItemKey>().is_err());
        assert!("raindrop".parse::<ItemKey>().is_err());
    }

    #[test]
    fn only_raindrop_keys_have_a_raindrop_id() {
        assert_eq!(ItemKey::raindrop(42).raindrop_id(), Some(42));
        let reddit = ItemKey::new(SourceKind::Reddit, "42").expect("key");
        assert_eq!(reddit.raindrop_id(), None);
    }
}
