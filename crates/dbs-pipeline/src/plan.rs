//! Dry run: what a batch would do, without fetching or writing.

use std::fmt;

use url::Url;

use crate::ledger::Ledger;
use crate::source::{Body, ItemKey, Listing};

/// What would happen to one item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Fetch,
    /// A rendered document, written without a fetch.
    Write,
    AlreadySettled,
    DuplicateOf(ItemKey),
    Rejected(String),
}

/// One line of a dry-run plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub key: Option<ItemKey>,
    /// The link to fetch; empty for a document or a rejected item.
    pub url: String,
    pub action: Action,
}

impl fmt::Display for Planned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key = self
            .key
            .as_ref()
            .map(ItemKey::to_string)
            .unwrap_or_else(|| "-".to_string());
        let action = match &self.action {
            Action::Fetch => "fetch".to_string(),
            Action::Write => "write".to_string(),
            Action::AlreadySettled => "settled earlier".to_string(),
            Action::DuplicateOf(owner) => format!("duplicate of {owner}"),
            Action::Rejected(reason) => format!("rejected: {reason}"),
        };
        write!(f, "{key}\t{action}\t{}", self.url)
    }
}

/// Plans the listing against an in-memory ledger (never written).
pub fn plan(ledger: &mut Ledger, listing: &Listing) -> Vec<Planned> {
    let mut lines: Vec<Planned> = listing
        .items
        .iter()
        .map(|item| {
            let link = match &item.body {
                Body::Link(link) => Some(&link.url),
                Body::Document(_) | Body::Incomplete { .. } => None,
            };
            let action = if ledger.is_settled(&item.key) {
                Action::AlreadySettled
            } else if let Some(url) = link {
                ledger
                    .claim_url(&item.key, url)
                    .map_or(Action::Fetch, Action::DuplicateOf)
            } else {
                Action::Write
            };
            Planned {
                key: Some(item.key.clone()),
                url: link.map(Url::to_string).unwrap_or_default(),
                action,
            }
        })
        .collect();
    lines.extend(listing.rejected.iter().map(|r| Planned {
        key: r.key.clone(),
        url: String::new(),
        action: Action::Rejected(r.reason.clone()),
    }));
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{Item, Link, Rejected};

    fn bookmark(id: u64, link: &str) -> Item {
        Item {
            key: ItemKey::raindrop(id),
            saved: None,
            tags: vec![],
            highlights: vec![],
            body: Body::Link(Link {
                url: Url::parse(link).expect("url"),
                title: String::new(),
            }),
        }
    }

    #[test]
    fn plans_fetch_duplicate_and_rejected_without_writing() {
        let (mut ledger, _) =
            Ledger::read_only(std::path::Path::new("/nonexistent/ledger.jsonl")).expect("empty");
        let listing = Listing {
            items: vec![
                bookmark(1, "https://e.com/a"),
                bookmark(2, "https://www.e.com/a/?utm_medium=x"),
            ],
            rejected: vec![Rejected {
                key: Some(ItemKey::raindrop(3)),
                reason: "missing or non-http(s) link".into(),
            }],
            warnings: vec![],
        };
        let lines: Vec<String> = plan(&mut ledger, &listing)
            .iter()
            .map(Planned::to_string)
            .collect();
        assert_eq!(
            lines,
            [
                "raindrop/1\tfetch\thttps://e.com/a",
                "raindrop/2\tduplicate of raindrop/1\thttps://www.e.com/a/?utm_medium=x",
                "raindrop/3\trejected: missing or non-http(s) link\t",
            ]
        );
    }

    #[test]
    fn a_document_is_planned_as_a_write_without_a_url() {
        let (mut ledger, _) =
            Ledger::read_only(std::path::Path::new("/nonexistent/ledger.jsonl")).expect("empty");
        let doc = dbs_clip::Clipped {
            title: "t".into(),
            frontmatter: "---\n---\n".into(),
            body: "b".into(),
            content_hash: "h".into(),
            quality: dbs_clip::Quality::Ok,
        };
        let listing = Listing {
            items: vec![Item {
                key: "youtube/dQw4w9WgXcQ".parse().expect("key"),
                saved: None,
                tags: vec![],
                highlights: vec![],
                body: Body::Document(doc),
            }],
            rejected: vec![],
            warnings: vec![],
        };
        let lines: Vec<String> = plan(&mut ledger, &listing)
            .iter()
            .map(Planned::to_string)
            .collect();
        assert_eq!(lines, ["youtube/dQw4w9WgXcQ\twrite\t"]);
    }
}
