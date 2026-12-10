//! A live view of the headless capture browser, so a person can sign in
//! from the web UI instead of on the server's own screen.
//!
//! The capture script (`scripts/capture_login.py`, `remote` mode) prints
//! each screencast frame as a `FRAME_PREFIX` line and reads [`Input`]
//! commands, one JSON object per line, from stdin. [`RemoteView`] sits
//! between that child process and two HTTP routes: it keeps only the
//! newest frame, and forwards validated input.
//!
//! Only session cookies come out of a capture, saved by the same
//! owner-only path as before. Frames (screenshots of the login page) are
//! held in memory and dropped when the capture ends.

use std::io::Write;
use std::process::ChildStdin;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

/// What the capture script prints before a base64 JPEG frame.
pub(crate) const FRAME_PREFIX: &str = "\u{1}F ";

/// Largest coordinate or text a client may send; the browser viewport is
/// 1024x720, so anything bigger is a client bug or abuse.
const MAX_COORD: u16 = 4096;
const MAX_TEXT_CHARS: usize = 512;
const MAX_KEY_CHARS: usize = 32;

/// One user action forwarded to the capture browser. Unknown fields or
/// shapes fail to deserialize, so nothing else reaches the script.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Input {
    Down {
        x: u16,
        y: u16,
    },
    Up {
        x: u16,
        y: u16,
    },
    Wheel {
        x: u16,
        y: u16,
        dy: i16,
    },
    /// A named key or chord Playwright accepts, e.g. `Enter`, `Control+a`.
    Key {
        key: String,
    },
    /// Printable text, typed key by key.
    Text {
        text: String,
    },
    /// Save the session and finish.
    Done,
    /// Finish without saving.
    Cancel,
}

impl Input {
    /// `Err` names what is out of bounds.
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        match self {
            Input::Down { x, y } | Input::Up { x, y } | Input::Wheel { x, y, .. }
                if *x > MAX_COORD || *y > MAX_COORD =>
            {
                Err("coordinates out of range")
            }
            Input::Key { key }
                if key.is_empty()
                    || key.chars().count() > MAX_KEY_CHARS
                    || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '+') =>
            {
                Err("invalid key")
            }
            Input::Text { text } if text.is_empty() || text.chars().count() > MAX_TEXT_CHARS => {
                Err("text must be 1-512 characters")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Default)]
struct Inner {
    stdin: Option<ChildStdin>,
    seq: u64,
    jpeg_b64: Option<String>,
}

/// Why [`RemoteView::send`] failed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SendError {
    /// No capture browser is running.
    Inactive,
    Invalid(&'static str),
    /// The browser exited while the command was being written.
    Gone,
}

/// A frame newer than the caller's `since`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) seq: u64,
    pub(crate) jpeg_b64: String,
}

#[derive(Default)]
pub(crate) struct RemoteView(Mutex<Inner>);

impl RemoteView {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Starts a view over `stdin`, dropping any earlier frame.
    pub(crate) fn attach(&self, stdin: ChildStdin) {
        let mut inner = self.lock();
        inner.stdin = Some(stdin);
        inner.jpeg_b64 = None;
    }

    /// Ends the view and drops the last frame.
    pub(crate) fn detach(&self) {
        let mut inner = self.lock();
        inner.stdin = None;
        inner.jpeg_b64 = None;
    }

    pub(crate) fn is_active(&self) -> bool {
        self.lock().stdin.is_some()
    }

    /// Stores a base64 JPEG as the newest frame.
    pub(crate) fn set_frame(&self, jpeg_b64: &str) {
        let mut inner = self.lock();
        inner.seq += 1;
        inner.jpeg_b64 = Some(jpeg_b64.to_string());
    }

    /// The newest frame if it is newer than `since`.
    pub(crate) fn frame_after(&self, since: u64) -> Option<Frame> {
        let inner = self.lock();
        let jpeg_b64 = inner.jpeg_b64.clone()?;
        (inner.seq > since).then_some(Frame {
            seq: inner.seq,
            jpeg_b64,
        })
    }

    /// Validates `input` and writes it to the capture browser.
    ///
    /// The write is a short line to a pipe the script drains every 40 ms,
    /// so it does not block in practice.
    pub(crate) fn send(&self, input: &Input) -> Result<(), SendError> {
        input.validate().map_err(SendError::Invalid)?;
        let mut line =
            serde_json::to_string(input).map_err(|_| SendError::Invalid("unencodable"))?;
        line.push('\n');
        let mut inner = self.lock();
        let stdin = inner.stdin.as_mut().ok_or(SendError::Inactive)?;
        stdin
            .write_all(line.as_bytes())
            .and_then(|()| stdin.flush())
            .map_err(|_| SendError::Gone)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_parses_the_wire_shapes() {
        let down: Input = serde_json::from_str(r#"{"t":"down","x":10,"y":20}"#).unwrap();
        assert_eq!(down, Input::Down { x: 10, y: 20 });
        let done: Input = serde_json::from_str(r#"{"t":"done"}"#).unwrap();
        assert_eq!(done, Input::Done);
    }

    #[test]
    fn input_rejects_unknown_shapes() {
        for bad in [
            r#"{"t":"eval","js":"1"}"#,
            r#"{"t":"down","x":1,"y":2,"extra":3}"#,
            r#"{"t":"down","x":-1,"y":2}"#,
            r#"{"t":"down","x":1}"#,
        ] {
            assert!(serde_json::from_str::<Input>(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn validate_bounds_coordinates_keys_and_text() {
        assert!(Input::Down { x: 4097, y: 0 }.validate().is_err());
        assert!(Input::Key {
            key: "Control+a".into()
        }
        .validate()
        .is_ok());
        assert!(Input::Key { key: "a b".into() }.validate().is_err());
        assert!(Input::Key { key: String::new() }.validate().is_err());
        assert!(Input::Text {
            text: "x".repeat(513)
        }
        .validate()
        .is_err());
        assert!(Input::Text {
            text: "hello\n".into()
        }
        .validate()
        .is_ok());
    }

    #[test]
    fn frames_are_served_only_when_newer() {
        let view = RemoteView::default();
        assert_eq!(view.frame_after(0), None);
        view.set_frame("AAA");
        assert_eq!(
            view.frame_after(0),
            Some(Frame {
                seq: 1,
                jpeg_b64: "AAA".into()
            })
        );
        assert_eq!(view.frame_after(1), None);
        view.set_frame("BBB");
        assert_eq!(view.frame_after(1).map(|f| f.jpeg_b64), Some("BBB".into()));
    }

    #[test]
    fn send_without_a_browser_is_inactive() {
        let view = RemoteView::default();
        assert!(!view.is_active());
        assert_eq!(view.send(&Input::Done), Err(SendError::Inactive));
        assert_eq!(
            view.send(&Input::Down { x: 9999, y: 0 }),
            Err(SendError::Invalid("coordinates out of range"))
        );
    }
}
