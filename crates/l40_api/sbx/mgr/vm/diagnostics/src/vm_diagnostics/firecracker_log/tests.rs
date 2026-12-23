use super::*;

const PANIC: &str = "Firecracker panicked at src/vmm/src/example.rs:10:5:";

fn line(level: &str, message: &str) -> String {
    format!("2026-10-19T00:00:00.123456789 [anonymous-instance:main:{level}] {message}\n")
}

fn panic_line() -> String {
    line("ERROR", PANIC)
}

/// A tail and the messages it hands on, with no file or log behind it.
struct Tail {
    tail: LogTail,
    admitting: bool,
}

impl Tail {
    fn new() -> Self {
        Self {
            tail: LogTail::new(PathBuf::new(), SystemTime::UNIX_EPOCH),
            admitting: true,
        }
    }

    /// What one poll that reads `text` hands on.
    fn poll(&mut self, text: &str) -> Vec<String> {
        self.accept(text, false)
    }

    fn accept(&mut self, text: &str, restarted: bool) -> Vec<String> {
        let read = LogRead {
            file: (0, 0),
            start: 0,
            restarted,
            chunk: text.as_bytes().to_vec(),
        };
        let mut messages = Vec::new();
        let admitting = self.admitting;
        self.tail.accept(read, "sbx", &mut |message| {
            messages.push(message.to_string());
            admitting
        });
        messages
    }
}

/// Firecracker writes a panic as one log line whose text spans several: the
/// location, then the panic's message on lines without a header. They become
/// one message, up to the next line with a header.
#[test]
fn a_panic_is_joined_with_its_message() {
    let long = "x".repeat(2 * 1024);
    let kept = "x".repeat(512 - PANIC.len() - 1);
    let replaced = "\u{fffd}".repeat(kept.len() / 3);
    // What follows the panic's first line, and what of it is kept.
    let cases = [
        (
            "mmap failed: Os { code: 12 }\n",
            " mmap failed: Os { code: 12 }",
        ),
        (
            "left != right\n  left: 1\n\n right: 2\n",
            " left != right left: 1 right: 2",
        ),
        (
            "expected [INFO] or [a:b:ERROR] here\n",
            " expected [INFO] or [a:b:ERROR] here",
        ),
        (
            "1TB [disk:INFO] unavailable\nmore\n",
            " 1TB [disk:INFO] unavailable more",
        ),
        ("bell\u{7}\n", " bell\u{fffd}"),
        (&format!("{long}\nmore\n"), &format!(" {kept}")),
        // Each replacement is three bytes, and the limit is on what is kept.
        (
            &format!("{}\n", "\u{7}".repeat(512)),
            &format!(" {replaced}"),
        ),
        ("", ""),
    ];
    for (message, joined) in cases {
        let text = format!(
            "no header, before\n{}{message}{}no header, after\n",
            panic_line(),
            line("WARN", "ends the panic")
        );
        assert_eq!(
            Tail::new().poll(&text),
            [format!("{PANIC}{joined}")],
            "{message:?}"
        );
    }
}

/// A panic's first line is handed on by the poll that reads it, since the
/// sandbox can be detached before another; a message only a later poll reads
/// is handed on then, and the size limit covers both.
#[test]
fn a_panic_message_read_by_a_later_poll_is_handed_on() {
    let mut tail = Tail::new();
    assert_eq!(tail.poll(&format!("{}mmap fai", panic_line())), [PANIC]);
    assert!(tail.poll("").is_empty());
    assert_eq!(tail.poll("led\n"), ["mmap failed"]);

    let rest = "x".repeat(512 - PANIC.len() - "mmap failed".len());
    assert_eq!(tail.poll(&format!("{}\n", "x".repeat(1024))), [rest]);
    assert!(tail.poll("past the limit\n").is_empty());
}

/// A line still unfinished past the line limit is dropped up to its newline,
/// however many polls that takes. A panic's message keeps its start, and a
/// panic before such a line is not lost.
#[test]
fn an_overlong_line_is_dropped_up_to_its_newline() {
    let long = "x".repeat(32 * 1024);
    let spaces = " ".repeat(32 * 1024);
    let kept = "x".repeat(512 - PANIC.len() - " start".len());
    let cases = [
        (format!("start{long}"), format!("{PANIC} start{kept}")),
        (format!("start{spaces}"), format!("{PANIC} start")),
        (
            format!("message\n{}", line("WARN", &long).trim_end()),
            format!("{PANIC} message"),
        ),
    ];
    for (text, message) in cases {
        let mut tail = Tail::new();
        assert_eq!(tail.poll(&format!("{}{text}", panic_line())), [message]);
        assert!(tail.poll(&long).is_empty());
        assert!(tail.poll("end\n").is_empty());
        assert_eq!(tail.poll(&line("ERROR", "next")), ["next"]);
    }
}

/// A message whose panic was over the rate limit is dropped with it, even once
/// the limit would let it through.
#[test]
fn a_rate_limited_panic_drops_its_message() {
    let mut tail = Tail::new();
    tail.admitting = false;
    assert_eq!(tail.poll(&panic_line()), [PANIC]);
    tail.admitting = true;
    assert!(tail.poll("message\n").is_empty());
}

/// A log that starts over is a new process's: its first lines are not the
/// message of the panic that ended the old one.
#[test]
fn a_restarted_log_does_not_continue_a_panic() {
    let mut tail = Tail::new();
    assert_eq!(tail.poll(&panic_line()), [PANIC]);
    assert!(tail.accept("no header\n", true).is_empty());
}

/// A log replaced by another file is read from its start, even when it is
/// already longer than what was read of the old one.
#[test]
fn a_replaced_log_is_read_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let mut tail = Tail::new();
    tail.tail = LogTail::new(log.clone(), SystemTime::UNIX_EPOCH);
    let read = |tail: &mut Tail| {
        let read = tail.tail.read().unwrap();
        let mut messages = Vec::new();
        tail.tail.accept(read, "sbx", &mut |message| {
            messages.push(message.to_string());
            true
        });
        messages
    };
    std::fs::write(&log, panic_line()).unwrap();
    assert_eq!(read(&mut tail), [PANIC]);

    let new = dir.path().join("new");
    let message = "x".repeat(2 * panic_line().len());
    std::fs::write(&new, line("ERROR", &message)).unwrap();
    std::fs::rename(&new, &log).unwrap();
    assert_eq!(read(&mut tail), [message]);
}
