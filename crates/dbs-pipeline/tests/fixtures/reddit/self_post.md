---
category: "[[Clippings]]"
author: "[[u/ferris]]"
title: "Why does the borrow checker reject this?"
source: "https://www.reddit.com/r/rust/comments/1h2self/slug/"
clipped: 2026-12-02
published: 2025-11-30
tags:
  - "reddit"
  - "rust"
source_kind: reddit
source_id: "t3_1h2self"
saved:
subreddit: "r/rust"
reddit_kind: post
score: 1234
flair: "Discussion"
link:
content_hash: 0114096c514deaa3f7c6675a8cc3a287edf656f3c8c8fab5988435a5da68903a
quality: ok
---

**r/rust** · u/ferris · 2025-11-30 · 1234 points

I have a `Vec<String>` and want to push while iterating.

```rust
for s in &v { v.push(s.clone()); }
```

## Top comments

### u/user11 · 500 points

Comment 11: iterate over indices or collect first.

#### ↳ u/replier112 · 6 points

Reply 2 to comment 11.

#### ↳ u/replier111 · 3 points

Reply 1 to comment 11.

### u/user00 · 100 points

Comment 0: iterate over indices or collect first.

#### ↳ u/replier02 · 6 points

Reply 2 to comment 0.

#### ↳ u/replier01 · 3 points

Reply 1 to comment 0.

### u/user01 · 95 points

Comment 1: iterate over indices or collect first.

#### ↳ u/replier12 · 6 points

Reply 2 to comment 1.

#### ↳ u/replier11 · 3 points

Reply 1 to comment 1.

### u/user02 · 90 points

Comment 2: iterate over indices or collect first.

#### ↳ u/replier22 · 6 points

Reply 2 to comment 2.

#### ↳ u/replier21 · 3 points

Reply 1 to comment 2.

### u/user03 · 85 points

Comment 3: iterate over indices or collect first.

#### ↳ u/replier32 · 6 points

Reply 2 to comment 3.

#### ↳ u/replier31 · 3 points

Reply 1 to comment 3.

### u/user04 · 80 points

Comment 4: iterate over indices or collect first.

#### ↳ u/replier42 · 6 points

Reply 2 to comment 4.

#### ↳ u/replier41 · 3 points

Reply 1 to comment 4.

### u/user05 · 75 points

Comment 5: iterate over indices or collect first.

#### ↳ u/replier52 · 6 points

Reply 2 to comment 5.

#### ↳ u/replier51 · 3 points

Reply 1 to comment 5.

### u/user06 · 70 points

Comment 6: iterate over indices or collect first.

#### ↳ u/replier62 · 6 points

Reply 2 to comment 6.

#### ↳ u/replier61 · 3 points

Reply 1 to comment 6.

### u/user07 · 65 points

Comment 7: iterate over indices or collect first.

#### ↳ u/replier72 · 6 points

Reply 2 to comment 7.

#### ↳ u/replier71 · 3 points

Reply 1 to comment 7.

### u/user08 · 60 points

Comment 8: iterate over indices or collect first.

#### ↳ u/replier82 · 6 points

Reply 2 to comment 8.

#### ↳ u/replier81 · 3 points

Reply 1 to comment 8.
