//! ferrometer's own log in the form that the journal takes from the standard
//! error of a service: each line starts with its syslog priority as `<N>`,
//! as sd-daemon(3) says, and has no time, no level and no colors. The
//! journal keeps a time of its own for each entry, and removes the prefix.

use std::backtrace::Backtrace;
use std::ffi::OsStr;
use std::fmt;
use std::fs::File;
use std::os::fd::AsFd;
use std::os::unix::fs::MetadataExt;
use std::panic::PanicHookInfo;
use std::thread;

use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, format::Writer};
use tracing_subscriber::registry::LookupSpan;

/// The syslog priority `err`.
const ERR: u8 = 3;

/// Formats an event as `<N>target: fields`. The journal makes an entry of
/// each line, so each further line of an event with newlines in it starts
/// with `<N>` too.
pub struct JournalFormat;

impl<S, N> FormatEvent<S, N> for JournalFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let priority = match *event.metadata().level() {
            Level::ERROR => ERR,
            Level::WARN => 4,                 // warning
            Level::INFO => 6,                 // info
            Level::DEBUG | Level::TRACE => 7, // debug
        };
        let mut text = format!("{}: ", event.metadata().target());
        ctx.field_format()
            .format_fields(Writer::new(&mut text), event)?;
        write_lines(&mut writer, priority, &text)
    }
}

/// What a panic hook has to say of `panic`, called on the thread that
/// panicked: the thread, the place and the message, as Rust's own hook has
/// them, and a backtrace if `rust_backtrace`, the value of `RUST_BACKTRACE`,
/// asks for one.
pub fn panic_text(panic: &PanicHookInfo<'_>, rust_backtrace: Option<&OsStr>) -> String {
    let thread = thread::current();
    let mut text = format!("thread '{}' panicked", thread.name().unwrap_or("<unnamed>"));
    if let Some(location) = panic.location() {
        text += &format!(" at {location}");
    }
    let payload = panic.payload();
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("Box<dyn Any>");
    text += &format!(":\n{message}");
    match rust_backtrace.map(OsStr::as_encoded_bytes) {
        None | Some(b"0") => {}
        Some(b"full") => text += &format!("\nstack backtrace:\n{:#}", Backtrace::force_capture()),
        Some(_) => text += &format!("\nstack backtrace:\n{}", Backtrace::force_capture()),
    }
    text
}

/// The error that ends the process or the text of a panic, `text`, as the
/// journal takes it: each of its lines with the priority `err`.
pub fn error_lines(text: &str) -> String {
    let mut lines = String::new();
    write_lines(&mut lines, ERR, text).expect("a string takes every line");
    lines
}

fn write_lines(writer: &mut impl fmt::Write, priority: u8, text: &str) -> fmt::Result {
    text.split('\n')
        .try_for_each(|line| writeln!(writer, "<{priority}>{line}"))
}

/// Whether `stream` is the stream of the journal that `journal_stream`, the
/// value of `JOURNAL_STREAM`, names as `<device>:<inode>`, as systemd.exec(5)
/// says. The variable alone doesn't tell: the processes that a service
/// starts inherit it, wherever their output goes.
pub fn is_journal(stream: impl AsFd, journal_stream: Option<&OsStr>) -> bool {
    let Some(journal_stream) = journal_stream else {
        return false;
    };
    let metadata = stream
        .as_fd()
        .try_clone_to_owned()
        .and_then(|stream| File::from(stream).metadata());
    metadata.is_ok_and(|stream| journal_stream == &*format!("{}:{}", stream.dev(), stream.ino()))
}

/// What `future` logs in the journal's form, as `logged` has it.
#[cfg(all(
    test,
    any(
        feature = "forwarder-otlphttp",
        feature = "collector-prometheus",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    )
))]
pub fn logged_by(future: impl Future<Output = ()>) -> String {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    logged(|| runtime.block_on(future))
}

/// What `log` logs in the journal's form at every level, what the libraries
/// log among it, with the colors of the subscriber on, which the form leaves
/// out.
#[cfg(test)]
pub fn logged(log: impl FnOnce()) -> String {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex, Once};

    #[derive(Clone, Default)]
    struct Output(Arc<Mutex<Vec<u8>>>);

    impl Write for Output {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // An event that a test without a subscriber logs first can stay off in
    // every thread, so they all get one. `init` also takes in what a library
    // logs with the crate `log`.
    static EVERYWHERE: Once = Once::new();
    EVERYWHERE.call_once(|| {
        tracing_subscriber::fmt()
            .with_max_level(Level::TRACE)
            .with_writer(io::sink)
            .init();
    });

    let output = Output::default();
    let writer = output.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::TRACE)
        .with_ansi(true)
        .with_writer(move || writer.clone())
        .event_format(JournalFormat)
        .finish();
    tracing::subscriber::with_default(subscriber, log);
    let bytes = output.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use super::*;

    #[test]
    fn starts_a_line_with_the_priority_of_its_level() {
        let output = logged(|| {
            tracing::error!(target: "demo", "one");
            tracing::warn!(target: "demo", count = 2, "two");
            tracing::info!(target: "demo", name = "x", "three");
            tracing::debug!(target: "demo", "four");
            tracing::trace!(target: "demo", "five");
        });
        assert_eq!(
            output,
            "<3>demo: one\n\
             <4>demo: two count=2\n\
             <6>demo: three name=\"x\"\n\
             <7>demo: four\n\
             <7>demo: five\n"
        );
    }

    #[test]
    fn starts_each_line_of_an_event_with_the_priority() {
        let output = logged(|| {
            let error = "HTTP 502: <html>\n\n<b>bad gateway</b>\n";
            tracing::warn!(target: "demo", error = %error, attempt = 1, "failed\ntwice");
        });
        assert_eq!(
            output,
            "<4>demo: failed\n\
             <4>twice error=HTTP 502: <html>\n\
             <4>\n\
             <4><b>bad gateway</b>\n\
             <4> attempt=1\n"
        );
    }

    #[test]
    fn starts_each_line_of_the_last_error_with_the_priority() {
        assert_eq!(error_lines("Error: boom"), "<3>Error: boom\n");
        assert_eq!(
            error_lines("Error: boom\n\nCaused by:\n    bang"),
            "<3>Error: boom\n<3>\n<3>Caused by:\n<3>    bang\n"
        );
    }

    /// What the hook writes for a panic of `panic` on a thread named `demo`,
    /// without the place, for each of `variables` as `RUST_BACKTRACE`.
    fn lines_of_panic<const N: usize>(
        variables: [Option<&'static str>; N],
        panic: impl FnOnce() + Send + 'static,
    ) -> [String; N] {
        use std::panic;
        use std::sync::{Mutex, mpsc};

        // The hook is that of every test, so the others keep theirs.
        static HOOK: Mutex<()> = Mutex::new(());
        let hook = HOOK.lock().unwrap();
        let (tx, rx) = mpsc::channel();
        let previous = panic::take_hook();
        let (start, started) = mpsc::channel();
        let demo = thread::Builder::new()
            .name("demo".to_string())
            .spawn(move || {
                started.recv().unwrap();
                panic()
            })
            .unwrap();
        let id = demo.thread().id();
        panic::set_hook(Box::new(move |panic| {
            if thread::current().id() == id {
                let lines = variables.map(|variable| {
                    let text = panic_text(panic, variable.map(OsStr::new));
                    error_lines(text.trim_end())
                });
                let _ = tx.send(lines);
            } else {
                previous(panic);
            }
        }));
        start.send(()).unwrap();
        assert!(demo.join().is_err());
        drop(hook);
        rx.recv().unwrap().map(|lines| {
            let (first, rest) = lines.split_once('\n').unwrap();
            let place = first.strip_prefix("<3>thread 'demo' panicked at src/journal_log.rs:");
            let place = place.and_then(|place| place.strip_suffix(':'));
            assert!(
                place.is_some_and(|place| place.split(':').all(|n| n.parse::<u32>().is_ok())),
                "the first line lacks its priority, the thread or the place: {first}"
            );
            rest.to_string()
        })
    }

    #[test]
    fn starts_each_line_of_a_panic_with_the_priority() {
        let count = 2;
        assert_eq!(
            lines_of_panic([None, Some("0")], move || panic!(
                "boom {count}\n\n    bang"
            )),
            ["<3>boom 2\n<3>\n<3>    bang\n"; 2]
        );
        assert_eq!(
            lines_of_panic([None], || panic!("boom\nbang")),
            ["<3>boom\n<3>bang\n"]
        );
        assert_eq!(
            lines_of_panic([None], || std::panic::panic_any(1)),
            ["<3>Box<dyn Any>\n"]
        );
    }

    #[test]
    fn has_the_backtrace_of_a_panic_that_the_variable_asks_for() {
        let [short, full] = lines_of_panic([Some("1"), Some("full")], || panic!("boom"));
        for lines in [&short, &full] {
            assert!(
                lines.starts_with("<3>boom\n<3>stack backtrace:\n<3>   0: "),
                "no backtrace in:\n{lines}"
            );
            assert!(
                lines.lines().all(|line| line.starts_with("<3>")),
                "a line of the backtrace lacks its priority:\n{lines}"
            );
        }
        let address = "<3>   0:     0x";
        assert!(!short.contains(address), "addresses in:\n{short}");
        assert!(full.contains(address), "no addresses in:\n{full}");
    }

    #[test]
    fn takes_only_the_stream_that_the_variable_names_for_the_journal() {
        let (stream, other) = UnixStream::pair().unwrap();
        let numbers = |stream: &UnixStream| {
            let stream = File::from(stream.as_fd().try_clone_to_owned().unwrap());
            let metadata = stream.metadata().unwrap();
            (metadata.dev(), metadata.ino())
        };
        let (device, inode) = numbers(&stream);
        let (other_device, other_inode) = numbers(&other);
        let is_journal = |value: &str| is_journal(&stream, Some(value.as_ref()));

        assert!(is_journal(&format!("{device}:{inode}")));

        assert!(!is_journal(&format!("{other_device}:{other_inode}")));
        assert!(!is_journal(&format!("{}:{inode}", device + 1)));
        for malformed in [
            String::new(),
            ":".to_string(),
            device.to_string(),
            format!("{device}:"),
            format!(":{inode}"),
            format!("{device}:{inode}:"),
            format!("{device}:{inode} "),
            format!("{device} {inode}"),
            "device:inode".to_string(),
        ] {
            assert!(!is_journal(&malformed), "took {malformed:?}");
        }
        assert!(!super::is_journal(&stream, None));
    }
}
