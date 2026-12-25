//! The real binary stops when Lazi closes its stdin. It never connects to Mezon here.

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[test]
fn the_process_ends_within_two_seconds_of_closing_stdin() {
    let mut plugin = Command::new(env!("CARGO_BIN_EXE_lazi-plugin-mezon"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the plugin starts");
    let mut stdin = plugin.stdin.take().expect("stdin");
    let mut stdout = BufReader::new(plugin.stdout.take().expect("stdout"));

    // An answer shows that it runs, so that only the stop is measured.
    writeln!(
        stdin,
        r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"locale":"en"}}}}"#
    )
    .expect("the plugin reads");
    let mut line = String::new();
    stdout.read_line(&mut line).expect("an answer");
    assert!(line.contains(r#""id":"mezon""#), "{line}");

    drop(stdin);
    let start = Instant::now();
    let status = loop {
        if let Some(status) = plugin.try_wait().expect("a status") {
            break status;
        }
        if start.elapsed() >= Duration::from_secs(2) {
            let _ = plugin.kill();
            let _ = plugin.wait();
            panic!("still running after 2 seconds");
        }
        sleep(Duration::from_millis(5));
    };
    assert!(status.success(), "{status}");
}
