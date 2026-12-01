//! Starting helper processes without flashing a console window.
//!
//! On Windows, a console program started by a process that has no
//! console of its own (`dbs serve` run in the background, or a
//! connector it started) gets a brand-new console window, which flashes
//! on screen for as long as the child runs. The server's scheduler
//! rediscovers every connector once a minute, so without this the desktop
//! flashed a dozen windows every minute. `CREATE_NO_WINDOW` starts the
//! child with no console window instead. Its piped or null stdio is
//! unaffected, and a GUI program it starts (a browser) still shows.
//!
//! Only for children whose stdio is piped or discarded: a child that
//! inherits the terminal (`dbs update-ytdlp`'s pip output) must keep
//! the parent's console, so those spawns don't use this.

use std::process::Command;

/// Windows' `CREATE_NO_WINDOW` process-creation flag.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Sets `cmd` to start without a console window on Windows; does
/// nothing elsewhere. Returns `cmd` for chaining.
pub fn no_console_window(cmd: &mut Command) -> &mut Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hidden_child_still_returns_its_piped_output() {
        // `rustc` is always present where these tests build.
        let output = no_console_window(&mut Command::new("rustc"))
            .arg("--version")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).starts_with("rustc "));
    }
}
