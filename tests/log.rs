//! The form of the log that `ferrometer run` writes to its standard error:
//! the journal's when `JOURNAL_STREAM` names that very stream, and the usual
//! one anywhere else, with colors on a terminal alone. The error that ends
//! ferrometer and the message of a panic go there too, and standard output
//! has only what a command prints as its result. Runs the real binary,
//! because what matters is the streams that the process has.
#![cfg(all(feature = "collector-unix", feature = "forwarder-otlphttp"))]

use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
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
             error=HTTP 500 Internal Server Error: refused for the test backoff_ms="
        ),
        "`forward failed` lacks its priority:\n{output}"
    );
    assert!(
        output.contains(
            "\n<7>ferrometer::pipeline: collected collector=first line\n<7>second line count="
        ),
        "a line of a message of two lines lacks its priority:\n{output}"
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

#[test]
fn goes_on_when_nothing_reads_the_log() {
    let dir = directory("unread");
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configuration(&dir, &receiver);
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut child = ferrometer(&["run"], &config)
        .stdout(Stdio::null())
        .stderr(writer)
        .spawn()
        .unwrap();

    receiver.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + DEADLINE;
    let mut requests = 0;
    while requests < 2 && Instant::now() < deadline && child.try_wait().unwrap().is_none() {
        match receiver.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                refuse(stream);
                requests += 1;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
    let _ = signal::kill(Pid::from_raw(child.id() as i32), Signal::SIGTERM);
    drop(receiver);
    let status = child.wait().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        requests == 2 && status.success(),
        "a log that nothing reads ended ferrometer: {status} after {requests} request(s)"
    );
}

#[test]
fn has_the_error_that_ends_it_with_its_priority_on_the_stream_of_the_journal() {
    let dir = directory("error-journal");
    let config = dir.join("config.toml");
    for (text, lines) in REFUSED {
        std::fs::write(&config, text).unwrap();
        for command in ["run", "config-check"] {
            let (output, log) = on_the_stream_of_the_journal(ferrometer(&[command], &config));
            let expected: String = lines.iter().map(|line| format!("<3>{line}\n")).collect();
            assert_eq!(log, expected, "the error of `ferrometer {command}`");
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
        }
    }

    let (output, log) = on_the_stream_of_the_journal(ferrometer(&["rum"], &config));
    assert!(
        log.starts_with("<3>error: unrecognized subcommand 'rum'\n")
            && log.lines().all(|line| line.starts_with("<3>")),
        "a line of the error of an unknown command lacks its priority:\n{log}"
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn has_the_error_that_ends_it_without_a_priority_anywhere_else() {
    let dir = directory("error-pipe");
    let config = dir.join("config.toml");
    for (text, lines) in REFUSED {
        std::fs::write(&config, text).unwrap();
        for command in ["run", "config-check"] {
            let output = ferrometer(&[command], &config)
                .env(JOURNAL_STREAM, "1:1")
                .output()
                .unwrap();
            let log = String::from_utf8(output.stderr).unwrap();
            assert_eq!(
                log.trim_end().lines().collect::<Vec<_>>(),
                lines,
                "the error of `ferrometer {command}`"
            );
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn has_a_panic_with_its_priority_on_the_stream_of_the_journal() {
    let dir = directory("panic-journal");
    for (variable, backtrace) in [("0", false), ("1", true)] {
        let mut command = panicking(&dir);
        command.env("RUST_BACKTRACE", variable);
        let (output, log) = on_the_stream_of_the_journal(command);
        let (place, rest) = log.split_once('\n').unwrap_or_default();
        assert!(
            place.starts_with("<3>thread 'main' panicked at ")
                && rest.starts_with(&format!("<3>{PANIC}\n")),
            "the message of a panic lacks its priority:\n{log}"
        );
        assert!(
            log.lines().all(|line| line.starts_with("<3>")),
            "a line of a panic lacks its priority:\n{log}"
        );
        assert_eq!(log.contains("\n<3>stack backtrace:\n"), backtrace, "{log}");
        assert!(!output.status.success());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn has_a_panic_without_a_priority_anywhere_else() {
    let dir = directory("panic-pipe");
    let output = panicking(&dir).env(JOURNAL_STREAM, "1:1").output().unwrap();
    let log = String::from_utf8(output.stderr).unwrap();
    assert!(
        log.contains(&format!("\n{PANIC}\nnote: run with `RUST_BACKTRACE=1`"))
            && !log.contains("<3>"),
        "not what Rust says of a panic:\n{log}"
    );
    assert!(!output.status.success());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The message of the panic of `panicking`.
const PANIC: &str = "failed printing to stdout: No space left on device (os error 28)";

/// ferrometer with a command whose result has nowhere to go, which makes
/// `println!` panic.
fn panicking(dir: &Path) -> Command {
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configuration(dir, &receiver);
    let mut command = ferrometer(&["config-check"], &config);
    command.stdout(File::options().write(true).open("/dev/full").unwrap());
    command
}

#[test]
fn leaves_the_result_of_a_command_on_standard_output() {
    let dir = directory("result");
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configuration(&dir, &receiver);
    for (argument, result) in [
        (
            "config-check",
            "Configuration is valid. 1 collector(s), 1 forwarder(s), 0 log shipper(s) \
             configured.\n",
        ),
        ("--version", "ferrometer "),
        ("--help", "Sends the metrics of a Linux host"),
    ] {
        let (output, log) = on_the_stream_of_the_journal(ferrometer(&[argument], &config));
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            stdout.starts_with(result),
            "`{argument}` printed:\n{stdout}"
        );
        assert_eq!(log, "", "`{argument}` wrote to standard error");
        assert!(output.status.success());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Configurations that ferrometer refuses, and the lines of the error.
const REFUSED: [(&str, &[&str]); 4] = [
    (
        "[instance]\nname = \"log-test\"\n",
        &["Error: config error: at least one collector must be configured"],
    ),
    (
        "[instance]\nnome = \"log-test\"\n",
        &[
            "Error: config error: failed to parse config: line 2, column 1: unknown field `nome`, expected `name`",
        ],
    ),
    (
        "[instance]\nname = \"log-test\"\n\
         [metrics.collectors.system]\ntype = \"unix\"\ndisk-devices = \"(\"\n\
         [metrics.forwarders.local]\ntype = \"otlphttp\"\nendpoint = \"http://127.0.0.1:1\"\n",
        &[
            "Error: config error: collector system: invalid disk-devices regex: regex parse error:",
            "    (",
            "    ^",
            "error: unclosed group",
        ],
    ),
    (
        "[instance]\nname = \"log-test\"\n\
         [metrics.collectors.system]\ntype = \"unix\"\ninterval = \"9999999999999999h\"\n\
         [metrics.forwarders.local]\ntype = \"otlphttp\"\nendpoint = \"http://127.0.0.1:1\"\n",
        &[
            "Error: config error: collector system: interval, 9999999999999999h, must be at most 8760h",
        ],
    ),
];

/// Runs `command` with its standard error on a socket that `JOURNAL_STREAM`
/// names, and gives what it wrote there too.
fn on_the_stream_of_the_journal(mut command: Command) -> (Output, String) {
    let (mut reader, writer) = UnixStream::pair().unwrap();
    let writer = File::from(OwnedFd::from(writer));
    command
        .env(JOURNAL_STREAM, device_and_inode(&writer))
        .stderr(writer);
    let output = command.output().unwrap();
    drop(command);
    let mut log = String::new();
    reader.read_to_string(&mut log).unwrap();
    (output, log)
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

/// A new directory for the files of the test `name`.
fn directory(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("ferrometer-log-test-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A configuration in `dir` whose forwarder sends to `receiver`. Its
/// collector has a name of two lines, which ferrometer logs as it is.
fn configuration(dir: &Path, receiver: &TcpListener) -> PathBuf {
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[instance]
name = "log-test"

[metrics.collectors."first line\nsecond line"]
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
    config
}

/// ferrometer with `arguments` and the configuration file `config`, without
/// the variables that change its log.
fn ferrometer(arguments: &[&str], config: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ferrometer"));
    command
        .args(arguments)
        .arg("-c")
        .arg(config)
        .env_remove("RUST_LOG")
        .env_remove("NO_COLOR")
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LIB_BACKTRACE")
        .env_remove(JOURNAL_STREAM)
        .env("NO_PROXY", "127.0.0.1");
    command
}

/// What ferrometer logs to `writer`, the other end of `reader`, at `debug`
/// and above, until its forwarder has failed. It has to leave its standard
/// output empty.
fn log_of(
    name: &str,
    mut reader: impl Read + Send + 'static,
    writer: File,
    environment: &[(&str, &str)],
) -> String {
    let dir = directory(name);
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configuration(&dir, &receiver);
    std::thread::spawn(move || receiver.incoming().flatten().for_each(refuse));

    let mut command = ferrometer(&["run", "-v"], &config);
    command
        .envs(environment.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(writer));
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
    let stdout = child.wait_with_output().unwrap().stdout;
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        stdout.is_empty(),
        "standard output has:\n{}",
        String::from_utf8_lossy(&stdout)
    );
    assert!(
        ended && stopping,
        "ferrometer did not log a failed request and stop:\n{output}"
    );
    output
}

/// Answer the request on `stream` with an error.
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
    let body = "refused for the test";
    let _ = write!(
        stream,
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}
