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
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// What the capture script prints before a base64 JPEG frame.
pub(crate) const FRAME_PREFIX: &str = "\u{1}F ";

/// Largest coordinate or text a client may send; the browser viewport is
/// 1024x720, so anything bigger is a client bug or abuse.
const MAX_COORD: u16 = 4096;
const MAX_TEXT_CHARS: usize = 512;
const MAX_KEY_CHARS: usize = 32;
/// Most commands one request may carry (a burst of typing or scrolling).
pub(crate) const MAX_BATCH: usize = 64;
/// Batches that may wait for the browser to read them. The script only
/// starts reading stdin once the page has loaded, so input sent earlier
/// queues here (bounded) rather than blocking a request on a full pipe.
const MAX_PENDING_BATCHES: usize = 32;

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
    /// Feeds the writer thread that owns the browser's stdin.
    input: Option<SyncSender<String>>,
    seq: u64,
    jpeg_b64: Option<String>,
}

/// Why [`RemoteView::send`] failed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SendError {
    /// No capture browser is running.
    Inactive,
    Invalid(&'static str),
    /// The browser has not read earlier input yet (it is still starting).
    Busy,
    /// The browser exited, or its input pipe closed.
    Gone,
}

/// A frame newer than the caller's `since`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) seq: u64,
    pub(crate) jpeg_b64: String,
}

/// What [`RemoteView::wait_frame`] saw.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct View {
    pub(crate) active: bool,
    pub(crate) frame: Option<Frame>,
}

/// The newest frame plus the pipe back to the browser. `changed` pings
/// waiting viewers on every frame and on attach/detach, so a request can
/// sleep until there is something to show instead of being polled.
#[derive(Default)]
pub(crate) struct RemoteView {
    inner: Mutex<Inner>,
    changed: watch::Sender<()>,
}

impl RemoteView {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The current state, waiting up to `wait` for a frame newer than
    /// `since` when a browser is running and has none yet. Returns at
    /// once when no browser is running.
    pub(crate) async fn wait_frame(&self, since: u64, wait: Duration) -> View {
        let mut rx = self.changed.subscribe();
        let look = || View {
            active: self.is_active(),
            frame: self.frame_after(since),
        };
        let first = look();
        if wait.is_zero() || !first.active || first.frame.is_some() {
            return first;
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            if tokio::time::timeout_at(deadline, rx.changed())
                .await
                .is_err()
            {
                return look();
            }
            let now = look();
            if !now.active || now.frame.is_some() {
                return now;
            }
        }
    }

    /// Starts a view over `stdin`, dropping any earlier frame.
    pub(crate) fn attach(&self, stdin: impl Write + Send + 'static) {
        let (tx, rx) = mpsc::sync_channel::<String>(MAX_PENDING_BATCHES);
        // A dedicated thread does the blocking pipe writes. It ends when the
        // view detaches (the sender drops) or the pipe breaks (the receiver
        // drops, which `send_all` reports as `Gone`).
        let mut stdin = stdin;
        std::thread::spawn(move || {
            for lines in rx {
                if stdin
                    .write_all(lines.as_bytes())
                    .and_then(|()| stdin.flush())
                    .is_err()
                {
                    break;
                }
            }
        });
        let mut inner = self.lock();
        inner.input = Some(tx);
        inner.jpeg_b64 = None;
        drop(inner);
        self.changed.send_replace(());
    }

    /// Ends the view and drops the last frame.
    pub(crate) fn detach(&self) {
        let mut inner = self.lock();
        inner.input = None;
        inner.jpeg_b64 = None;
        drop(inner);
        self.changed.send_replace(());
    }

    pub(crate) fn is_active(&self) -> bool {
        self.lock().input.is_some()
    }

    /// Stores a base64 JPEG as the newest frame.
    pub(crate) fn set_frame(&self, jpeg_b64: &str) {
        let mut inner = self.lock();
        inner.seq += 1;
        inner.jpeg_b64 = Some(jpeg_b64.to_string());
        drop(inner);
        self.changed.send_replace(());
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

    /// Validates every command, then writes them in order in one go: a
    /// bad command rejects the whole batch before anything is sent.
    ///
    /// Queues the lines for the writer thread, so this never blocks on the
    /// pipe; a browser that is not reading yet yields `Busy`, not a stall.
    pub(crate) fn send_all(&self, inputs: &[Input]) -> Result<(), SendError> {
        if inputs.len() > MAX_BATCH {
            return Err(SendError::Invalid("too many commands"));
        }
        let mut lines = String::new();
        for input in inputs {
            input.validate().map_err(SendError::Invalid)?;
            lines.push_str(
                &serde_json::to_string(input).map_err(|_| SendError::Invalid("unencodable"))?,
            );
            lines.push('\n');
        }
        let inner = self.lock();
        let tx = inner.input.as_ref().ok_or(SendError::Inactive)?;
        tx.try_send(lines).map_err(|e| match e {
            TrySendError::Full(_) => SendError::Busy,
            TrySendError::Disconnected(_) => SendError::Gone,
        })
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

    #[tokio::test]
    async fn wait_frame_returns_at_once_without_a_browser() {
        let view = RemoteView::default();
        let t = std::time::Instant::now();
        let seen = view.wait_frame(0, Duration::from_secs(5)).await;
        assert!(!seen.active && seen.frame.is_none());
        assert!(t.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn wait_frame_wakes_on_a_new_frame_and_times_out_without_one() {
        let view = std::sync::Arc::new(RemoteView::default());
        // Active, but no frame within the wait: comes back empty.
        view.attach(std::io::sink());
        let idle = view.wait_frame(0, Duration::from_millis(50)).await;
        assert!(idle.active && idle.frame.is_none());
        // A frame arriving mid-wait ends it early.
        let setter = view.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            setter.set_frame("AAA");
        });
        let t = std::time::Instant::now();
        let seen = view.wait_frame(0, Duration::from_secs(5)).await;
        assert_eq!(seen.frame.map(|f| f.jpeg_b64), Some("AAA".into()));
        assert!(t.elapsed() < Duration::from_secs(2));
        // Detaching ends a wait with `active: false`.
        let closer = view.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            closer.detach();
        });
        let gone = view.wait_frame(1, Duration::from_secs(5)).await;
        assert!(!gone.active);
    }

    #[test]
    fn a_batch_is_validated_whole_and_bounded() {
        let view = RemoteView::default();
        let ok = Input::Text { text: "a".into() };
        let bad = Input::Down { x: 9999, y: 0 };
        assert_eq!(
            view.send_all(&[ok.clone(), bad]),
            Err(SendError::Invalid("coordinates out of range"))
        );
        assert_eq!(
            view.send_all(&vec![ok.clone(); MAX_BATCH + 1]),
            Err(SendError::Invalid("too many commands"))
        );
        assert_eq!(view.send_all(&[ok]), Err(SendError::Inactive));
    }

    /// A writer that blocks until `release` is dropped, then fails.
    struct Stalled(mpsc::Receiver<()>);
    impl Write for Stalled {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            let _ = self.0.recv();
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_browser_that_is_not_reading_yields_busy_then_gone_never_a_stall() {
        let view = RemoteView::default();
        let (release, gate) = mpsc::channel();
        view.attach(Stalled(gate));
        let cmd = [Input::Text { text: "x".into() }];
        // The writer takes one batch and blocks; the queue holds the rest.
        let mut result = Ok(());
        for _ in 0..(MAX_PENDING_BATCHES + 8) {
            result = view.send_all(&cmd);
            if result.is_err() {
                break;
            }
        }
        assert_eq!(result, Err(SendError::Busy));
        // Once the pipe breaks, sends report Gone.
        drop(release);
        for _ in 0..200 {
            if view.send_all(&cmd) == Err(SendError::Gone) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("never reported Gone");
    }

    #[test]
    fn send_without_a_browser_is_inactive() {
        let view = RemoteView::default();
        assert!(!view.is_active());
        assert_eq!(view.send_all(&[Input::Done]), Err(SendError::Inactive));
        assert_eq!(
            view.send_all(&[Input::Down { x: 9999, y: 0 }]),
            Err(SendError::Invalid("coordinates out of range"))
        );
    }
}
