//! The form of the log that `ferrometer run` writes to its standard output:
//! the journal's when `JOURNAL_STREAM` names that very stream, and the usual
//! one anywhere else, with colors on a terminal alone. Runs the real binary,
//! because what matters is the stream that the process has.
#![cfg(all(feature = "collector-unix", feature = "forwarder-otlphttp"))]

use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;

/// Generous: the first request fails within milliseconds of the first
/// collection.
const DEADLINE: Duration = Duration::from_secs(20);

const ESCAPE: char = '\x1b';

#[test]
fn has_the_form_of_the_journal_on_its_stream() {
    let (reader, writer) = UnixStream::pair().unwrap();
    let writer = File::from(OwnedFd::from(writer));
    let journal_stream = device_and_inode(&writer);
    let output = log_of(
        "journal",
        reader,
        writer,
        &[(JOURNAL_STREAM, &journal_stream)],
    );

    assert!(
        output.starts_with("<6>ferrometer::pipeline: pipeline started collectors=1 forwarders=1\n"),
        "not the journal's form on the stream that JOURNAL_STREAM names:\n{output}"
    );
    assert!(
        output.contains(
            "\n<4>ferrometer::forwarder::otlphttp: forward failed forwarder=\"local\" \
             error=HTTP 500 Internal Server Error: first line\n<4>second line\n<4> backoff_ms="
        ),
        "a line of `forward failed` lacks its priority:\n{output}"
    );
    assert!(!output.contains(ESCAPE), "colors in:\n{output}");
}

#[test]
fn has_the_usual_form_on_a_stream_that_the_variable_does_not_name() {
    let (reader, writer) = UnixStream::pair().unwrap();
    let journal_stream = device_and_inode(&File::from(OwnedFd::from(reader.try_clone().unwrap())));
    let writer = File::from(OwnedFd::from(writer));
    let output = log_of(
        "inherited",
        reader,
        writer,
        &[(JOURNAL_STREAM, &journal_stream)],
    );
    assert_usual_form_without_colors(&output);
}

#[test]
fn has_the_usual_form_without_colors_in_a_pipe() {
    let (reader, writer) = std::io::pipe().unwrap();
    let writer = File::from(OwnedFd::from(writer));
    let output = log_of("pipe", reader, writer, &[]);
    assert_usual_form_without_colors(&output);
}

#[test]
fn has_colors_on_a_terminal_unless_no_color_is_set() {
    let log_of_terminal = |name, environment| {
        let terminal = nix::pty::openpty(None, None).unwrap();
        let (reader, writer) = (File::from(terminal.master), File::from(terminal.slave));
        log_of(name, reader, writer, environment)
    };
    let output = log_of_terminal("terminal", &[]);
    assert!(
        output.contains(&format!("{ESCAPE}[32m INFO{ESCAPE}[0m")),
        "no colors on a terminal:\n{output}"
    );
    let output = log_of_terminal("no-color", &[("NO_COLOR", "1")]);
    assert_usual_form_without_colors(&output);
}

const JOURNAL_STREAM: &str = "JOURNAL_STREAM";

fn device_and_inode(stream: &File) -> String {
    let metadata = stream.metadata().unwrap();
    format!("{}:{}", metadata.dev(), metadata.ino())
}

fn assert_usual_form_without_colors(output: &str) {
    let first = output.lines().next().unwrap_or_default();
    let (time, rest) = first.split_once(' ').unwrap_or_default();
    assert!(
        time.ends_with('Z')
            && rest == " INFO ferrometer::pipeline: pipeline started collectors=1 forwarders=1",
        "not the usual form, with the time and the level:\n{output}"
    );
    assert!(!output.contains(ESCAPE), "colors in:\n{output}");
}

/// What ferrometer logs to `writer`, the other end of `reader`, until its
/// forwarder has failed on an answer of several lines.
fn log_of(
    name: &str,
    mut reader: impl Read + Send + 'static,
    writer: File,
    environment: &[(&str, &str)],
) -> String {
    let dir =
        std::env::temp_dir().join(format!("ferrometer-log-test-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    std::fs::write(
        &config,
        format!(
            r#"
[instance]
name = "log-test"

[metrics.collectors.system]
type = "unix"
interval = "1s"
collectors = ["loadavg"]

[metrics.forwarders.local]
type = "otlphttp"
endpoint = "http://{}"
"#,
            receiver.local_addr().unwrap()
        ),
    )
    .unwrap();
    std::thread::spawn(move || receiver.incoming().flatten().for_each(refuse));

    let mut command = Command::new(env!("CARGO_BIN_EXE_ferrometer"));
    command
        .arg("run")
        .arg("-c")
        .arg(&config)
        .env_remove("RUST_LOG")
        .env_remove("NO_COLOR")
        .env_remove(JOURNAL_STREAM)
        .env("NO_PROXY", "127.0.0.1")
        .envs(environment.iter().copied())
        .stdout(Stdio::from(writer));
    let mut child = command.spawn().unwrap();
    // It holds a copy of `writer`, without which `reader` ends with the child.
    drop(command);

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut bytes = [0; 4096];
        // The terminal of a process that is gone fails to read.
        while let Ok(count @ 1..) = reader.read(&mut bytes) {
            if tx.send(bytes[..count].to_vec()).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + DEADLINE;
    let mut output = Vec::new();
    let mut stopping = false;
    let ended = loop {
        match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(bytes) => output.extend(bytes),
            Err(mpsc::RecvTimeoutError::Disconnected) => break true,
            Err(mpsc::RecvTimeoutError::Timeout) => break false,
        }
        if !stopping && String::from_utf8_lossy(&output).contains("backoff_ms") {
            signal::kill(Pid::from_raw(child.id() as i32), Signal::SIGTERM).unwrap();
            stopping = true;
        }
    };
    let output = String::from_utf8(output).unwrap();
    if !ended {
        let _ = child.kill();
    }
    child.wait().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        ended && stopping,
        "ferrometer did not log a failed request and stop:\n{output}"
    );
    output
}

/// Answer the request on `stream` with an error of two lines, and a newline
/// at its end.
fn refuse(mut stream: TcpStream) {
    let mut request = Vec::new();
    let mut bytes = [0; 4096];
    // The last chunk of the body is empty.
    while !request.ends_with(b"0\r\n\r\n") {
        match stream.read(&mut bytes) {
            Ok(count @ 1..) => request.extend_from_slice(&bytes[..count]),
            _ => return,
        }
    }
    let body = "first line\nsecond line\n";
    let _ = write!(
        stream,
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}
