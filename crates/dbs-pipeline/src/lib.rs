//! Knowledge pipeline, first stages (Mill Board #1308, parent #763):
//! saved items are fetched (live page, then Raindrop's stored copy, then
//! the Wayback Machine), clipped to markdown by `dbs-clip`, and written
//! one file per [`source::ItemKey`] as `<source>/<id>.md`, with every
//! outcome recorded in an append-only ledger so batches resume. Items
//! whose source already holds the content arrive as rendered documents
//! and skip fetch and clip (#1663).
//!
//! Ports and adapters: [`source::Source`] (adapters
//! [`source::RaindropApi`], [`reddit::RedditSaved`] and
//! [`youtube::YouTubeSource`]), the fetch chain [`fetch::Fetcher`] over a
//! [`fetch::CopyStore`], the [`ledger::Ledger`], and [`runner::run`]
//! which composes them.

pub mod fetch;
pub mod ledger;
pub mod plan;
pub mod reddit;
pub mod runner;
pub mod similar;
pub mod source;
pub mod youtube;
