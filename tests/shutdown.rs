//! `ferrometer run` has to stop gracefully on the signals it is actually
//! stopped with: SIGTERM from systemd, SIGINT from a terminal. Runs the real
//! binary, because what matters is which signals the process handles.
#![cfg(all(feature = "collector-unix", feature = "forwarder-otlphttp"))]

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use tokio::net::TcpSocket;

/// Generous: startup and a clean stop each take milliseconds.
const DEADLINE: Duration = Duration::from_secs(20);

#[test]
fn sigterm_stops_gracefully() {
    stops_gracefully_on(Signal::SIGTERM);
}

#[test]
fn sigint_stops_gracefully() {
    stops_gracefully_on(Signal::SIGINT);
}

fn stops_gracefully_on(signal: Signal) {
    let dir = std::env::temp_dir().join(format!(
        "ferrometer-shutdown-test-{}-{signal}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    // A port nothing listens on: sends fail at once, so the forwarder has
    // metrics buffered and a final flush to attempt when the signal comes.
    // The socket keeps the port from the servers of other tests until
    // ferrometer has exited.
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = socket.local_addr().unwrap().port();
    std::fs::write(
        &config,
        format!(
            r#"
[instance]
name = "shutdown-test"

[metrics.collectors.system]
type = "unix"
interval = "1s"
collectors = ["loadavg"]

[metrics.forwarders.closed]
type = "otlphttp"
endpoint = "http://127.0.0.1:{port}"
"#
        ),
    )
    .unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_ferrometer"))
        .arg("run")
        .arg("-c")
        .arg(&config)
        .env("NO_COLOR", "1")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = stderr_lines(&mut child);
    let deadline = Instant::now() + DEADLINE;
    let mut output = Vec::new();

    // The signal handlers are installed before the pipeline starts.
    if !read_lines(&lines, deadline, &mut output, Some("pipeline started")) {
        let _ = child.kill();
        panic!("ferrometer did not start:\n{}", output.join("\n"));
    }

    signal::kill(Pid::from_raw(child.id() as i32), signal).unwrap();

    // Stderr closes when the process is gone.
    read_lines(&lines, deadline, &mut output, None);
    if Instant::now() >= deadline {
        let _ = child.kill();
        panic!(
            "ferrometer did not stop on {signal}:\n{}",
            output.join("\n")
        );
    }
    let status = child.wait().unwrap();
    drop(socket);
    let output = output.join("\n");
    std::fs::remove_dir_all(&dir).unwrap();

    assert!(
        status.success(),
        "{signal} ended the process with {status} instead of a clean exit:\n{output}"
    );
    for message in ["received shutdown signal", "shutdown complete"] {
        assert!(output.contains(message), "no `{message}` in:\n{output}");
    }
}

fn stderr_lines(child: &mut Child) -> Receiver<String> {
    let stderr = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

/// Collect lines into `output` until one contains `until` (true), or the
/// stream ends or `deadline` passes (false). With no `until`, reads to the
/// end of the stream.
fn read_lines(
    lines: &Receiver<String>,
    deadline: Instant,
    output: &mut Vec<String>,
    until: Option<&str>,
) -> bool {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let Ok(line) = lines.recv_timeout(left) else {
            return false;
        };
        let found = until.is_some_and(|needle| line.contains(needle));
        output.push(line);
        if found {
            return true;
        }
    }
}
